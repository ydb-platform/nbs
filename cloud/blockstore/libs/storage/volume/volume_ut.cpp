#include "volume_ut.h"

#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/storage/api/fresh_blocks_writer.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/volume_model.h>
#include <cloud/blockstore/libs/storage/model/composite_id.h>
#include <cloud/blockstore/libs/storage/partition/part_actor.h>
#include <cloud/blockstore/libs/storage/partition_common/events_private.h>
#include <cloud/blockstore/libs/storage/partition_nonrepl/model/processing_blocks.h>
#include <cloud/blockstore/libs/storage/stats_service/stats_service_events_private.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>
#include <cloud/blockstore/libs/storage/testlib/tablet_boot_info.h>
#include <cloud/blockstore/libs/storage/testlib/ut_helpers.h>
#include <cloud/blockstore/libs/storage/volume/actors/follower_disk_actor.h>

#include <contrib/ydb/core/control/immediate_control_board_impl.h>

#include <util/system/hostname.h>
#include <util/thread/lfqueue.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NKikimr;

using namespace NCloud::NBlockStore::NStorage::NPartition;

using namespace NCloud::NStorage;

using namespace NTestVolume;

using namespace NTestVolumeHelpers;

namespace NTestVolumeHelpers {

////////////////////////////////////////////////////////////////////////////////

TBlockRange64 GetBlockRangeById(ui32 blockIndex)
{
    return TBlockRange64::WithLength(1024 * blockIndex, 1024);
}

}   // namespace NTestVolumeHelpers

////////////////////////////////////////////////////////////////////////////////

enum class ETransferMethod
{
    Write,
    Zero
};

IOutputStream& operator<<(IOutputStream& out, ETransferMethod rhs)
{
    switch (rhs) {
        case ETransferMethod::Write:
            out << "Write";
            break;
        case ETransferMethod::Zero:
            out << "Zero";
            break;
    }
    return out;
}

////////////////////////////////////////////////////////////////////////////////

class TTestProfileLog final: public IProfileLog
{
private:
    TLockFreeQueue<IProfileLog::TRecord>& Queue;

public:
    explicit TTestProfileLog(TLockFreeQueue<IProfileLog::TRecord>& queue)
        : Queue(queue)
    {}

    void Start() final
    {}

    void Stop() final
    {}

    void Write(TRecord record) final
    {
        Queue.Enqueue(std::move(record));
    }

    bool Flush() final
    {
        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeTest)
{
    Y_UNIT_TEST(ShouldUpdateVolumeConfig)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
    }

    Y_UNIT_TEST(ShouldLazilyStartPartitions)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        const auto partitionTabletId = NKikimr::MakeTabletID(0, HiveId, 2);

        auto actorId = runtime->AllocateEdgeActor(0);
        runtime->SendToPipe(
            partitionTabletId,
            actorId,
            new TEvService::TEvReadBlocksRequest(),
            0,
            GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEventRethrow<TEvService::TEvReadBlocksResponse>(
            handle,
            TDuration::Seconds(1)
        );

        // after UpdateVolumeConfig partitions should be available
        UNIT_ASSERT(handle);

        volume.RebootTablet();

        actorId = runtime->AllocateEdgeActor(0);
        runtime->SendToPipe(
            partitionTabletId,
            actorId,
            new TEvService::TEvReadBlocksRequest(),
            0,
            GetPipeConfigWithRetries());

        handle.Reset();
        runtime->GrabEdgeEventRethrow<TEvService::TEvReadBlocksResponse>(
            handle,
            TDuration::Seconds(1)
        );

        // but after volume tablet reboot partitions should be offline
        UNIT_ASSERT(!handle);

        // StatVolume should start partitions and return OK
        volume.SendStatVolumeRequest();
        auto statVolumeResponse = volume.RecvStatVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, statVolumeResponse->GetStatus());

        actorId = runtime->AllocateEdgeActor(0);
        runtime->SendToPipe(
            partitionTabletId,
            actorId,
            new TEvService::TEvReadBlocksRequest(),
            0,
            GetPipeConfigWithRetries());

        handle.Reset();
        runtime->GrabEdgeEventRethrow<TEvService::TEvReadBlocksResponse>(
            handle,
            TDuration::Seconds(1)
        );

        // after StatVolume partitions should be available again
        UNIT_ASSERT(handle);

        volume.RebootTablet();

        // DescribeBlocks should start partitions and return OK
        volume.SendDescribeBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            TString());
        auto describeBlockResponse = volume.RecvDescribeBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, describeBlockResponse->GetStatus());
    }

    Y_UNIT_TEST(ShouldCorrectlyRestartPartition)
    {
        constexpr size_t MAX_ERROR_COUNT = 7;
        constexpr TDuration INCREMENT_TIME = TDuration::MilliSeconds(500);
        constexpr TDuration MAX_TIME = TDuration::MilliSeconds(2'000);

        NProto::TStorageServiceConfig config;
        config.SetTabletRebootCoolDownIncrement(INCREMENT_TIME.MilliSeconds());
        config.SetTabletRebootCoolDownMax(MAX_TIME.MilliSeconds());
        config.SetThrottlingEnabled(false);
        config.SetMaxWriteBlobErrorsBeforeSuicide(1);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WaitReady();

        bool suppressFailure = false;
        bool shouldStart = false;
        size_t errorCount = 0;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPutResult: {
                        if (suppressFailure || errorCount >= MAX_ERROR_COUNT) {
                            break;
                        }
                        auto msg = event->Get<TEvBlobStorage::TEvPutResult>();
                        msg->Status = NKikimrProto::ERROR;
                        ++errorCount;
                        shouldStart = true;
                        break;
                    }
                    case TEvPartition::EvWaitReadyResponse: {
                        shouldStart = false;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const auto range = TBlockRange64::WithLength(0, 1024);
        const auto suppressFailureFunction = [&](const auto& func) {
            suppressFailure = true;
            func();
            suppressFailure = false;
        };
        const auto writeBlockRangeFunction = [&](ui32 status) {
            volume.SendWriteBlocksRequest(range, clientInfo.GetClientId());
            auto response = volume.RecvWriteBlocksResponse(TDuration::Zero());
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(status, response->GetStatus());
        };

        TDuration prev = TDuration::Zero();
        TDuration curr = INCREMENT_TIME;

        // Increment RetryTimeout until it reaches MaxRetryTimeout.
        while (prev < curr && errorCount < MAX_ERROR_COUNT) {
            // Partition shut down.
            writeBlockRangeFunction(E_REJECTED);

            UNIT_ASSERT(shouldStart);

            suppressFailureFunction([&]() {
                // Partition has not been started yet.
                writeBlockRangeFunction(E_REJECTED);
            });

            suppressFailureFunction([&]() {
                runtime->DispatchEvents({}, prev);
            });

            // Not enough time skipped, need one more cycle.
            UNIT_ASSERT(shouldStart);
            suppressFailureFunction([&]() {
                writeBlockRangeFunction(E_REJECTED);
            });

            suppressFailureFunction([&]() {
                runtime->DispatchEvents({}, INCREMENT_TIME);
            });

            UNIT_ASSERT(!shouldStart);

            suppressFailureFunction([&]() {
                // Partition is up.
                writeBlockRangeFunction(S_OK);
            });

            prev = curr;
            curr = Min(curr + INCREMENT_TIME, MAX_TIME);
        }

        // Work with MaxRetryTimeout.
        while (errorCount < MAX_ERROR_COUNT) {
            // Partition shut down.
            writeBlockRangeFunction(E_REJECTED);

            UNIT_ASSERT(shouldStart);

            suppressFailureFunction([&]() {
                // Partition has not been started yet.
                writeBlockRangeFunction(E_REJECTED);
            });

            suppressFailureFunction([&]() {
                runtime->DispatchEvents({}, curr - INCREMENT_TIME);
            });

            // Not enough time skipped, need one more cycle.
            UNIT_ASSERT(shouldStart);
            suppressFailureFunction([&]() {
                writeBlockRangeFunction(E_REJECTED);
            });

            suppressFailureFunction([&]() {
                runtime->DispatchEvents({}, INCREMENT_TIME);
            });

            UNIT_ASSERT(!shouldStart);

            suppressFailureFunction([&]() {
                // Partition is up.
                writeBlockRangeFunction(S_OK);
            });
        }

        // Partition won't crash on new request, because all errors have passed.
        writeBlockRangeFunction(S_OK);

        // Move time further to get ahead of deadline => when tablet fails it
        // will reset timeout and deadline, because it has been working for
        // a long time without failures.
        runtime->AdvanceCurrentTime(curr);

        prev = TDuration::Zero();
        curr = INCREMENT_TIME;
        errorCount = 0;

        // Partition crash.
        writeBlockRangeFunction(E_REJECTED);

        // We should skip INCREMENT_TIME, because first start failed. And the
        // second one performed immediately. Cannot check first start, because
        // TTestActorRuntime is not flexible enough.
        suppressFailureFunction([&]() {
            runtime->DispatchEvents({}, INCREMENT_TIME);
        });

        suppressFailureFunction([&]() {
            // Partition is up.
            writeBlockRangeFunction(S_OK);
        });
    }

    Y_UNIT_TEST(ShouldAllocateDiskDuringUpdateVolumeConfig)
    {
        auto runtime = PrepareTestActorRuntime();

        const auto expectedBlockCount = DefaultDeviceBlockSize * DefaultDeviceBlockCount
            / DefaultBlockSize;
        const auto expectedDeviceCount = 3;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            expectedDeviceCount * expectedBlockCount);

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedBlockCount,
            devices[0].GetBlockCount()
        );
        UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedBlockCount,
            devices[1].GetBlockCount()
        );
        UNIT_ASSERT_VALUES_EQUAL("transport2", devices[2].GetTransportId());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedBlockCount,
            devices[2].GetBlockCount()
        );
    }

    Y_UNIT_TEST(ShouldStatNonreplicatedVolume)
    {
        auto runtime = PrepareTestActorRuntime();

        const auto blockCount = DefaultDeviceBlockSize * DefaultDeviceBlockCount
            / DefaultBlockSize;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blockCount);

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& v = stat->Record.GetVolume();
        UNIT_ASSERT_VALUES_EQUAL("vol0", v.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL("folder", v.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL("cloud", v.GetCloudId());
        UNIT_ASSERT_VALUES_EQUAL(1, v.GetConfigVersion());
        UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, v.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(blockCount, v.GetBlocksCount());
        const auto& devices = v.GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
        UNIT_ASSERT_VALUES_EQUAL(
            blockCount,
            devices[0].GetBlockCount()
        );
    }

    Y_UNIT_TEST(ShouldForwardRequestsToNonreplicatedPartition)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        TVolumeClient volumeClient1(*runtime);
        TVolumeClient volumeClient2(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());

        const auto& disk = state->Disks.at("vol0");
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL("", disk.PoolName);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volumeClient1.AddClient(clientInfo);
            const auto& volume = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, volume.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                volume.GetDevices(0).GetTransportId()
            );
        }
        UNIT_ASSERT_VALUES_EQUAL(clientInfo.GetClientId(), disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            0);
        volumeClient2.AddClient(clientInfo2);

        UNIT_ASSERT_VALUES_EQUAL(clientInfo.GetClientId(), disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(1, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL(clientInfo2.GetClientId(), disk.ReaderClientIds[0]);

        volumeClient1.WriteBlocks(TBlockRange64::MakeOneBlock(0), clientInfo.GetClientId(), 1);
        auto resp = volumeClient1.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());
        const auto& bufs = resp->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[0]);

        volume.RemoveClient(clientInfo.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(1, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL(clientInfo2.GetClientId(), disk.ReaderClientIds[0]);

        volume.RemoveClient(clientInfo2.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());
    }

    Y_UNIT_TEST(ShouldForwardRequestsToNonreplicatedPartitionDuringMigration)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        TVolumeClient client1(*runtime);
        TVolumeClient client2(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            const auto& migrations = stat->Record.GetVolume().GetMigrations();
            UNIT_ASSERT_VALUES_EQUAL(3, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport2", devices[2].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(0, migrations.size());
        }

        const auto& disk = state->Disks.at("vol0");
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL("", disk.PoolName);

        // registering a writer
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = client1.AddClient(clientInfo);
            const auto& volume = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(3, volume.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                volume.GetDevices(0).GetTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport1",
                volume.GetDevices(1).GetTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2",
                volume.GetDevices(2).GetTransportId()
            );
        }
        UNIT_ASSERT_VALUES_EQUAL(clientInfo.GetClientId(), disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());

        // writing some data whose migration we will test
        const auto range1 = TBlockRange64::MakeOneBlock(5);
        const auto range2 = TBlockRange64::MakeOneBlock(5 + blocksPerDevice);
        const auto range3 = TBlockRange64::MakeOneBlock(5 + 2 * blocksPerDevice);
        client1.WriteBlocksLocal(
            range1,
            clientInfo.GetClientId(),
            GetBlockContent(1)
        );
        client1.WriteBlocksLocal(
            range2,
            clientInfo.GetClientId(),
            GetBlockContent(2)
        );
        client1.WriteBlocksLocal(
            range3,
            clientInfo.GetClientId(),
            GetBlockContent(3)
        );

        state->MigrationMode = EMigrationMode::InProgress;

        TAutoPtr<IEventHandle> evRangeMigrated;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;

                if (event->GetTypeRewrite() == migratedEvent) {
                    auto range = event->Get<TMigratedEvent>()->Range;
                    if (range.Start > 1024) {
                        evRangeMigrated = event.Release();
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        client1.ReconnectPipe();
        client1.AddClient(clientInfo);
        volume.WaitReady();

        // checking that our volume sees the requested migrations
        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            const auto& migrations = stat->Record.GetVolume().GetMigrations();
            UNIT_ASSERT_VALUES_EQUAL(3, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport2", devices[2].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(2, migrations.size());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                migrations[0].GetSourceTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0_migration",
                migrations[0].GetTargetDevice().GetTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2",
                migrations[1].GetSourceTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2_migration",
                migrations[1].GetTargetDevice().GetTransportId()
            );
        }

        // adding a reader
        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            0);
        client2.AddClient(clientInfo2);

        UNIT_ASSERT_VALUES_EQUAL(clientInfo.GetClientId(), disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(1, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL(clientInfo2.GetClientId(), disk.ReaderClientIds[0]);

        UNIT_ASSERT(evRangeMigrated);

        // capturing w/z requests sent while our migration is in progress
        TVector<NProto::TWriteDeviceBlocksRequest> writeBlocksRequests;
        TVector<NProto::TZeroDeviceBlocksRequest> zeroBlocksRequests;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == TEvDiskAgent::EvWriteDeviceBlocksRequest) {
                    auto* msg = event->Get<TEvDiskAgent::TEvWriteDeviceBlocksRequest>();
                    if (msg->Record.GetBlocks().BuffersSize() != 1024) {
                        writeBlocksRequests.push_back(msg->Record);
                    }
                } else if (event->GetTypeRewrite() == TEvDiskAgent::EvZeroDeviceBlocksRequest) {
                    auto* msg = event->Get<TEvDiskAgent::TEvZeroDeviceBlocksRequest>();
                    zeroBlocksRequests.push_back(msg->Record);
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // sending some write/zero requests
        // TODO: send write/zero requests to all devices
        client1.WriteBlocksLocal(
            TBlockRange64::MakeClosedInterval(1, 2),
            clientInfo.GetClientId(),
            GetBlockContent(4)
        );
        client1.ZeroBlocks(
            TBlockRange64::MakeClosedInterval(2, 2),
            clientInfo.GetClientId());

        TVector<TString> blocks;
        auto sglist = ResizeBlocks(
            blocks,
            2,
            TString::TUninitialized(DefaultBlockSize)
        );
        auto resp = client1.ReadBlocksLocal(
            TBlockRange64::MakeClosedInterval(1, 2),
            TGuardedSgList(std::move(sglist)),
            clientInfo.GetClientId()
        );
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(4), blocks[0]);
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(0), blocks[1]);

        // checking that these write/zero requests were mirrored
        UNIT_ASSERT_VALUES_EQUAL(2, writeBlocksRequests.size());
        Sort(
            writeBlocksRequests.begin(),
            writeBlocksRequests.end(),
            [] (const auto& l, const auto& r) {
                return l.GetDeviceUUID() < r.GetDeviceUUID();
            }
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "uuid0",
            writeBlocksRequests[0].GetDeviceUUID()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            clientInfo.GetClientId(),
            writeBlocksRequests[0].GetHeaders().GetClientId()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultBlockSize,
            writeBlocksRequests[0].GetBlockSize()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            writeBlocksRequests[0].GetStartIndex()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4),
            writeBlocksRequests[0].GetBlocks().GetBuffers(0)
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4),
            writeBlocksRequests[0].GetBlocks().GetBuffers(1)
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "uuid0_migration",
            writeBlocksRequests[1].GetDeviceUUID()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            clientInfo.GetClientId(),
            writeBlocksRequests[1].GetHeaders().GetClientId()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultBlockSize,
            writeBlocksRequests[1].GetBlockSize()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            writeBlocksRequests[1].GetStartIndex()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4),
            writeBlocksRequests[1].GetBlocks().GetBuffers(0)
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4),
            writeBlocksRequests[1].GetBlocks().GetBuffers(1)
        );

        UNIT_ASSERT_VALUES_EQUAL(2, zeroBlocksRequests.size());
        Sort(
            zeroBlocksRequests.begin(),
            zeroBlocksRequests.end(),
            [] (const auto& l, const auto& r) {
                return l.GetDeviceUUID() < r.GetDeviceUUID();
            }
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "uuid0",
            zeroBlocksRequests[0].GetDeviceUUID()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            clientInfo.GetClientId(),
            zeroBlocksRequests[0].GetHeaders().GetClientId()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultBlockSize,
            zeroBlocksRequests[0].GetBlockSize()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            zeroBlocksRequests[0].GetStartIndex()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            zeroBlocksRequests[0].GetBlocksCount()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "uuid0_migration",
            zeroBlocksRequests[1].GetDeviceUUID()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            clientInfo.GetClientId(),
            zeroBlocksRequests[1].GetHeaders().GetClientId()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultBlockSize,
            zeroBlocksRequests[1].GetBlockSize()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            zeroBlocksRequests[1].GetStartIndex()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            zeroBlocksRequests[1].GetBlocksCount()
        );

        runtime->Send(evRangeMigrated.Release());
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // checking that DR was notified about a finished migration
        UNIT_ASSERT_VALUES_EQUAL(1, state->FinishMigrationRequests);

        state->MigrationMode = EMigrationMode::Finish;

        // reallocating disk
        volume.ReallocateDisk();
        client2.ReconnectPipe();
        client2.AddClient(clientInfo2);
        volume.WaitReady();

        // checking that our volume sees new device list
        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            const auto& migrations = stat->Record.GetVolume().GetMigrations();
            UNIT_ASSERT_VALUES_EQUAL(3, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0_migration", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport2_migration", devices[2].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(0, migrations.size());
        }

        // checking that our data has been in fact migrated
        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range1.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = client2.ReadBlocksLocal(
                range1,
                TGuardedSgList(std::move(sglist)),
                clientInfo2.GetClientId()
            );
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), blocks[0]);
        }

        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range2.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = client2.ReadBlocksLocal(
                range2,
                TGuardedSgList(std::move(sglist)),
                clientInfo2.GetClientId()
            );
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(2), blocks[0]);
        }

        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range3.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = client2.ReadBlocksLocal(
                range3,
                TGuardedSgList(std::move(sglist)),
                clientInfo2.GetClientId()
            );
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(3), blocks[0]);
        }

        client1.ReconnectPipe(); // reconnect since pipe was closed when client2 started read/write
        client1.RemoveClient(clientInfo.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(1, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL(clientInfo2.GetClientId(), disk.ReaderClientIds[0]);

        client2.RemoveClient(clientInfo2.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());
    }

    Y_UNIT_TEST(ShouldProperlyHandleBadMigrationConfiguration)
    {
        google::protobuf::RepeatedPtrField<NProto::TDeviceConfig> devices;

        *devices.Add() = MakeDevice("uuid0", "dev0", "transport0");
        *devices.Add() = MakeDevice(
            "uuid0_migration",
            "dev0_migration",
            "transport0_migration"
        );
        // misconfiguring source-target pair
        devices.begin()->SetBlocksCount(2 * DefaultDeviceBlockCount);

        auto diskRegistryState = MakeIntrusive<TDiskRegistryState>();
        diskRegistryState->Devices = TVector<NProto::TDeviceConfig>(
            devices.begin(),
            devices.end()
        );

        diskRegistryState->MigrationDevices["uuid0"] = devices[1];

        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        auto runtime = PrepareTestActorRuntime(config, diskRegistryState);

        NMonitoring::TDynamicCountersPtr counters = new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto badMigrationConfigCounter =
            counters->GetCounter("AppCriticalEvents/BadMigrationConfig", true);

        TVolumeClient volume(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blocksPerDevice
        );

        volume.WaitReady();

        UNIT_ASSERT_VALUES_EQUAL(0, badMigrationConfigCounter->Val());

        diskRegistryState->MigrationMode = EMigrationMode::InProgress;
        ui32 migratedRanges = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent
                    = TEvNonreplPartitionPrivate::EvRangeMigrated;
                if (event->GetTypeRewrite() == migratedEvent)
                {
                    ++migratedRanges;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        // checking that our volume sees the requested migrations
        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            const auto& migrations = stat->Record.GetVolume().GetMigrations();
            UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(1, migrations.size());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                migrations[0].GetSourceTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0_migration",
                migrations[0].GetTargetDevice().GetTransportId()
            );
        }

        UNIT_ASSERT_VALUES_EQUAL(1, badMigrationConfigCounter->Val());
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(0, migratedRanges);
    }

    void DoShouldEnsureRejectWriteZeroRequestsOverlappingWithMigrating(
        ui32 ioDepth)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        config.SetMaxMigrationIoDepth(ioDepth);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        TVolumeClient client1(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice);

        volume.WaitReady();

        // registering a writer
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        client1.AddClient(clientInfo);

        state->MigrationMode = EMigrationMode::InProgress;
        TAutoPtr<IEventHandle> evRangeMigrated;
        TBlockRange64 interceptedRange;
        TBlockRange64 lastMigratedRange;
        bool interceptMigration = true;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;

                if (event->GetTypeRewrite() == migratedEvent) {
                    lastMigratedRange = event->Get<TMigratedEvent>()->Range;
                    if (interceptMigration && !evRangeMigrated) {
                        interceptedRange = event->Get<TMigratedEvent>()->Range;
                        evRangeMigrated = event.Release();
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        client1.ReconnectPipe();
        client1.AddClient(clientInfo);
        volume.WaitReady();

        // Intercepting the migration. All write and zero requests overlapping
        // with it range will be rejected.
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(evRangeMigrated);

        {
            client1.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(interceptedRange.Start),
                clientInfo.GetClientId(),
                'a');
            auto response = client1.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        {
            client1.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(interceptedRange.End),
                clientInfo.GetClientId(),
                'a');
            auto response = client1.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        {
            client1.SendZeroBlocksRequest(
                TBlockRange64::MakeOneBlock(interceptedRange.Start),
                clientInfo.GetClientId());
            auto response = client1.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        {
            client1.SendZeroBlocksRequest(
                TBlockRange64::MakeOneBlock(interceptedRange.End),
                clientInfo.GetClientId());
            auto response = client1.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        // Send intercepted migration event.
        interceptMigration = false;
        runtime->Send(evRangeMigrated.Release());
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return lastMigratedRange == interceptedRange;
        };
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        // Write block after migration.
        client1.WriteBlocks(interceptedRange, clientInfo.GetClientId(), 'a');

        // Check that we have read what we have written.
        auto resp =
            client1.ReadBlocks(interceptedRange, clientInfo.GetClientId());
        const auto& bufs = resp->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(1024, bufs.size());
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent('a'), bufs[0]);
    }

    Y_UNIT_TEST(ShouldEnsureRejectWriteZeroRequestsOverlappingWithMigrating_1)
    {
        DoShouldEnsureRejectWriteZeroRequestsOverlappingWithMigrating(1);
    }

    Y_UNIT_TEST(ShouldEnsureRejectWriteZeroRequestsOverlappingWithMigrating_8)
    {
        DoShouldEnsureRejectWriteZeroRequestsOverlappingWithMigrating(8);
    }

    void DoShouldEnsureRejectMigratingOverlappingWithWriteRequest(ui32 ioDepth)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        config.SetMaxMigrationIoDepth(ioDepth);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        TVolumeClient client1(*runtime);

        const ui64 blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;
        const ui64 totalBlockCount = 3 * blocksPerDevice;
        // We are migrating the first and third devices.
        const ui64 totalRangesToMigrate =
            2 * blocksPerDevice * DefaultBlockSize / MigrationRangeSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            totalBlockCount);

        volume.WaitReady();

        // registering a writer
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        client1.AddClient(clientInfo);

        state->MigrationMode = EMigrationMode::InProgress;
        bool interceptMigrations = true;
        std::vector<TAutoPtr<IEventHandle>> interceptedMigrations;
        std::vector<TBlockRange64> allMigratedRanges;

        TAutoPtr<IEventHandle> evWriteCompleted;
        bool interceptWrite = true;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto completionEvent =
                    TEvNonreplPartitionPrivate::EvWriteOrZeroCompleted;
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;

                if (event->GetTypeRewrite() == migratedEvent) {
                    allMigratedRanges.push_back(
                        event->Get<TMigratedEvent>()->Range);
                    if (interceptMigrations) {
                        interceptedMigrations.push_back(event.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                if (interceptWrite &&
                    event->GetTypeRewrite() == completionEvent)
                {
                    evWriteCompleted = event.Release();
                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        client1.ReconnectPipe();
        client1.AddClient(clientInfo);
        volume.WaitReady();

        // Intercept write response. It will block migrating of last range.
        const auto writeRange = TBlockRange64::MakeOneBlock(totalBlockCount - 1);
        client1.SendWriteBlocksRequest(
            writeRange,
            clientInfo.GetClientId(),
            'a');
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(evWriteCompleted);

        // Return intercepted migrations.
        interceptMigrations = false;
        for (auto& migrationEvent: interceptedMigrations) {
            runtime->Send(migrationEvent.Release());
        }

        const size_t rangesMigratedBeforeStall = totalRangesToMigrate - 1;
        // Waiting for the migration to be almost done.
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {

                return allMigratedRanges.size() == rangesMigratedBeforeStall;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }
        const bool hasWriteRequestOverlaps = AnyOf(
            allMigratedRanges,
            [&](TBlockRange64 r) { return r.Overlaps(writeRange); });
        UNIT_ASSERT(!hasWriteRequestOverlaps);
        UNIT_ASSERT_VALUES_EQUAL(rangesMigratedBeforeStall, allMigratedRanges.size());

        // Finish the write, this should unblock migration of last range.
        interceptWrite = false;
        runtime->Send(evWriteCompleted.Release());

        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                bool overlaps = AnyOf(
                    allMigratedRanges,
                    [&](TBlockRange64 r) { return r.Overlaps(writeRange); });
                return overlaps;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        UNIT_ASSERT_VALUES_EQUAL(totalRangesToMigrate, allMigratedRanges.size());
    }

    Y_UNIT_TEST(ShouldEnsureRejectMigratingOverlappingWithWriteRequest_1)
    {
        DoShouldEnsureRejectMigratingOverlappingWithWriteRequest(1);
    }

    Y_UNIT_TEST(ShouldEnsureRejectMigratingOverlappingWithWriteRequest_8)
    {
        DoShouldEnsureRejectMigratingOverlappingWithWriteRequest(8);
    }

    Y_UNIT_TEST(ShouldRunMigrationForVolumesWithoutClients)
    {
        NProto::TStorageServiceConfig config;
        config.SetMaxMigrationBandwidth(999'999'999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice
        );

        volume.WaitReady();

        state->MigrationMode = EMigrationMode::InProgress;
        TBlockRange64 migratedRange;

        auto original = runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;
                if (event->GetTypeRewrite() == migratedEvent)
                {
                    migratedRange = event->Get<TMigratedEvent>()->Range;
                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(migratedRange.Size() == 1024);
        UNIT_ASSERT_VALUES_EQUAL(0, state->FinishMigrationRequests);

        runtime->SetObserverFunc(original);
        // rebooting volume to stop partition actors
        volume.RebootTablet();

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, state->FinishMigrationRequests);
    }

    Y_UNIT_TEST(ShouldForwardRequestsToNonreplicatedPartitionDuringMigrationWithRetriableDeviceErrors)
    {
        // TODO
    }

    Y_UNIT_TEST(ShouldForwardRequestsToNonreplicatedPartitionDuringMigrationWithFatalDeviceErrors)
    {
        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        NMonitoring::TDynamicCountersPtr counters = new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);

        auto migrationFailedCounter =
            counters->GetCounter("AppCriticalEvents/MigrationFailed", true);
        auto migrationNonRetriableErrorCounter =
            counters->GetCounter("AppCriticalEvents/MigrationNonRetriableError", true);

        TVolumeClient volume(*runtime);

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice
        );

        volume.WaitReady();

        // registering a writer
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        state->MigrationMode = EMigrationMode::InProgress;
        ui32 rangeMigratedCount = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                if (event->GetTypeRewrite() == migratedEvent) {
                    ++rangeMigratedCount;
                } else if (event->GetTypeRewrite() == TEvDiskAgent::EvReadDeviceBlocksResponse) {
                    auto* msg = event->Get<TEvDiskAgent::TEvReadDeviceBlocksResponse>();
                    *msg->Record.MutableError() = MakeError(E_FAIL, "failure");
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, rangeMigratedCount);
        UNIT_ASSERT_VALUES_EQUAL(0, state->FinishMigrationRequests);
        UNIT_ASSERT_VALUES_EQUAL(0, migrationFailedCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, migrationNonRetriableErrorCounter->Val());
    }

    Y_UNIT_TEST(ShouldRestoreMigrationIndexAfterReboot)
    {
        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;
        const auto indexCachingInterval = blocksPerDevice / 10;
        UNIT_ASSERT(indexCachingInterval > 0);

        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        config.SetMigrationIndexCachingInterval(indexCachingInterval);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice
        );

        volume.WaitReady();

        // registering a writer
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        // writing some data whose migration we will test
        const auto range1 = TBlockRange64::MakeOneBlock(5);
        const auto range2 = TBlockRange64::MakeOneBlock(5 + blocksPerDevice);
        const auto range3 =
            TBlockRange64::MakeOneBlock(5 + 2 * blocksPerDevice);
        volume.WriteBlocks(range1, clientInfo.GetClientId(), 1);
        volume.WriteBlocks(range2, clientInfo.GetClientId(), 2);
        volume.WriteBlocks(range3, clientInfo.GetClientId(), 3);

        state->MigrationMode = EMigrationMode::InProgress;

        const auto midIndex = range2.Start;
        ui32 migrationStartedCounter = 0;
        ui32 migrationProgressCounter = 0;

        bool drop = false;
        auto original = runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;
                if (event->GetTypeRewrite() == migratedEvent) {
                    auto* msg = event->Get<TMigratedEvent>();
                    if (msg->Range.Start > midIndex) {
                        drop = true;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                } else if (event->Recipient == MakeStorageStatsServiceId()
                        && event->GetTypeRewrite() == TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg = event->Get<TEvStatsService::TEvVolumeSelfCounters>();

                    migrationStartedCounter =
                        msg->VolumeSelfCounters->Simple.MigrationStarted.Value;
                    migrationProgressCounter =
                        msg->VolumeSelfCounters->Simple.MigrationProgress.Value;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);
        volume.WaitReady();

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(drop);
        UNIT_ASSERT_VALUES_EQUAL(0, state->FinishMigrationRequests);

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>()
        );
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, migrationStartedCounter);
        UNIT_ASSERT_VALUES_EQUAL(60, migrationProgressCounter);

        runtime->SetObserverFunc(original);
        volume.RebootTablet();
        volume.AddClient(clientInfo);

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;
                if (event->GetTypeRewrite() == migratedEvent) {
                    auto* msg = event->Get<TMigratedEvent>();
                    UNIT_ASSERT_C(
                        msg->Range.Start > midIndex - indexCachingInterval,
                        TStringBuilder() << "lagging migration index: " << msg->Range.Start
                    );
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.WaitReady();

        // checking that DR was notified about a finished migration
        UNIT_ASSERT_VALUES_EQUAL(1, state->FinishMigrationRequests);

        state->MigrationMode = EMigrationMode::Finish;

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);
        volume.WaitReady();

        // checking that our volume sees new device list
        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            const auto& migrations = stat->Record.GetVolume().GetMigrations();
            UNIT_ASSERT_VALUES_EQUAL(3, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0_migration", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport2_migration", devices[2].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(0, migrations.size());
        }

        // checking that our data has been in fact migrated
        {
            auto resp = volume.ReadBlocks(range1, clientInfo.GetClientId());
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[0]);
        }

        {
            auto resp = volume.ReadBlocks(range2, clientInfo.GetClientId());
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(2), bufs[0]);
        }

        {
            auto resp = volume.ReadBlocks(range3, clientInfo.GetClientId());
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(3), bufs[0]);
        }
    }

    Y_UNIT_TEST(ShouldThrottleMigration)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(4); // 1 request per second
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice
        );

        volume.WaitReady();

        // registering a writer
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        state->MigrationMode = EMigrationMode::InProgress;
        TBlockRange64 lastMigratedRange;
        ui32 migratedRanges = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                using TMigratedEvent =
                    TEvNonreplPartitionPrivate::TEvRangeMigrated;

                const auto migratedEvent =
                    TEvNonreplPartitionPrivate::EvRangeMigrated;

                if (event->GetTypeRewrite() == migratedEvent) {
                    lastMigratedRange = event->Get<TMigratedEvent>()->Range;
                    ++migratedRanges;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, migratedRanges);
        UNIT_ASSERT_VALUES_EQUAL(0, lastMigratedRange.Start);

        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(2, migratedRanges);
        UNIT_ASSERT_VALUES_EQUAL(1024, lastMigratedRange.Start);

        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(3, migratedRanges);
        UNIT_ASSERT_VALUES_EQUAL(2048, lastMigratedRange.Start);
    }

    void DoShouldMigrateAllBlocks(ui32 ioDepth, ui32 bandwidth)
    {
        constexpr auto BlocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;
        constexpr auto CacheMigrationIndexPerDeviceTimes = 8;

        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(bandwidth);
        config.SetMaxMigrationIoDepth(ioDepth);
        config.SetMigrationIndexCachingInterval(
            BlocksPerDevice / CacheMigrationIndexPerDeviceTimes);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        constexpr auto VolumeBlockCount = BlocksPerDevice * 2.5;
        // We will migrate only the first and third devices.
        constexpr auto MigrationRangesPerDevice =
            BlocksPerDevice * DefaultBlockSize / MigrationRangeSize;
        constexpr auto RangesToMigrateCount = MigrationRangesPerDevice * 2;
        constexpr auto TotalRangesInVolume = MigrationRangesPerDevice * 3;
        auto getDeviceBlocks = [&](ui32 deviceIndex) -> TBlockRange64
        {
            return TBlockRange64::WithLength(
                BlocksPerDevice * deviceIndex,
                BlocksPerDevice);
        };
        auto getMigrationRangeIndexByBlockStart = [&](ui64 start) -> ui32 {
            return start * DefaultBlockSize / MigrationRangeSize;
        };

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            VolumeBlockCount);

        volume.WaitReady();

        state->MigrationMode = EMigrationMode::InProgress;
        TVector<bool> migratedRanges(TotalRangesInVolume);
        ui32 totalMigratedRangesCount = 0;
        ui32 migrationStateUpdatedCount = 0;

        auto countMigratedRanges = [&](TAutoPtr<IEventHandle>& event)
        {
            using TMigratedEvent = TEvNonreplPartitionPrivate::TEvRangeMigrated;

            switch (event->GetTypeRewrite()) {
                case TEvNonreplPartitionPrivate::EvRangeMigrated: {
                    auto migratedRange = event->Get<TMigratedEvent>()->Range;
                    migratedRanges[getMigrationRangeIndexByBlockStart(
                        migratedRange.Start)] = true;
                    ++totalMigratedRangesCount;
                    break;
                }
                case TEvVolume::EvUpdateMigrationState: {
                    auto* ev = event->Get<TEvVolume::TEvUpdateMigrationState>();
                    constexpr auto CacheMigrationIndexTimes =
                        RangesToMigrateCount /
                        CacheMigrationIndexPerDeviceTimes;
                    auto expectedIndex = ++migrationStateUpdatedCount *
                                         BlocksPerDevice /
                                         CacheMigrationIndexTimes;
                    UNIT_ASSERT_VALUES_EQUAL(expectedIndex, ev->MigrationIndex);
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        runtime->SetObserverFunc(countMigratedRanges);

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvDiskRegistry::EvFinishMigrationRequest);
        runtime->DispatchEvents(options);

        UNIT_ASSERT_VALUES_EQUAL(
            RangesToMigrateCount,
            totalMigratedRangesCount);

        // Check that all blocks of the first and third device have been
        // migrated.
        auto checkAllBlockOfDeviceMigrated = [&](ui32 deviceIndex)
        {
            auto deviceBlocks = getDeviceBlocks(deviceIndex);
            ui32 start = getMigrationRangeIndexByBlockStart(deviceBlocks.Start);
            ui32 end = start + MigrationRangesPerDevice;
            for (ui32 i = start; i != end; ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    true,
                    migratedRanges[i],
                    TString("Range #") + i + " should be migrated");
            }
        };
        checkAllBlockOfDeviceMigrated(0);
        checkAllBlockOfDeviceMigrated(2);
    }

    Y_UNIT_TEST(ShouldMigrateWithDifferentioDepth)
    {
        DoShouldMigrateAllBlocks(1, 80);
        DoShouldMigrateAllBlocks(8, 80);
        DoShouldMigrateAllBlocks(16, 80);

        DoShouldMigrateAllBlocks(1, 1000000);
        DoShouldMigrateAllBlocks(8, 1000000);
        DoShouldMigrateAllBlocks(16, 1000000);
    }

    void DoShouldMigrateWhenErrorHappens(ui32 ioDepth, ui32 bandwidth)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(bandwidth);
        config.SetMaxMigrationIoDepth(ioDepth);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;
        const auto volumeBlockCount = blocksPerDevice * 2.5;
        // We will migrate only the first and third devices.
        const auto migrationRangesPerDevice =
            blocksPerDevice * DefaultBlockSize / MigrationRangeSize;
        const auto totalRangesInVolume = migrationRangesPerDevice * 3;
        auto getDeviceBlocks = [&](ui32 deviceIndex) -> TBlockRange64
        {
            return TBlockRange64::WithLength(
                blocksPerDevice * deviceIndex,
                blocksPerDevice);
        };
        auto getMigrationRangeIndexByBlockStart = [&](ui64 start) -> ui32 {
            return start * DefaultBlockSize / MigrationRangeSize;
        };

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            volumeBlockCount);

        volume.WaitReady();

        state->MigrationMode = EMigrationMode::InProgress;
        TVector<bool> migratedRanges(totalRangesInVolume);
        ui32 failOnMigratedRangeWithIndex = 0;

        auto countMigratedRanges = [&](TAutoPtr<IEventHandle>& event)
        {
            using TMigratedEvent = TEvNonreplPartitionPrivate::TEvRangeMigrated;

            const auto migratedEvent =
                TEvNonreplPartitionPrivate::EvRangeMigrated;

            if (event->GetTypeRewrite() == migratedEvent) {
                auto* msg = event->Get<TMigratedEvent>();
                auto migratedRangeIndex =
                    getMigrationRangeIndexByBlockStart(msg->Range.Start);
                if (migratedRangeIndex == failOnMigratedRangeWithIndex) {
                    failOnMigratedRangeWithIndex += 3;
                    const_cast<NProto::TError&>(msg->Error).SetCode(E_REJECTED);
                } else {
                    migratedRanges[migratedRangeIndex] = true;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        runtime->SetObserverFunc(countMigratedRanges);

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvDiskRegistry::EvFinishMigrationRequest);
        runtime->DispatchEvents(options);

        // Check that all blocks of the first and third device have been
        // migrated.
        auto checkAllBlockOfDeviceMigrated = [&](ui32 deviceIndex)
        {
            auto deviceBlocks = getDeviceBlocks(deviceIndex);
            ui32 start = getMigrationRangeIndexByBlockStart(deviceBlocks.Start);
            ui32 end = start + migrationRangesPerDevice;
            for (ui32 i = start; i != end; ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    true,
                    migratedRanges[i],
                    TString("Range #") + i + " should be migrated");
            }
        };
        checkAllBlockOfDeviceMigrated(0);
        checkAllBlockOfDeviceMigrated(2);
    }

    Y_UNIT_TEST(ShouldMigrateWhenErrorHappens)
    {
        DoShouldMigrateWhenErrorHappens(1, 80);
        DoShouldMigrateWhenErrorHappens(8, 80);
        DoShouldMigrateWhenErrorHappens(16, 80);

        DoShouldMigrateWhenErrorHappens(1, 1000000);
        DoShouldMigrateWhenErrorHappens(8, 1000000);
        DoShouldMigrateWhenErrorHappens(16, 1000000);
    }

    Y_UNIT_TEST(ShouldUseZeroBlocksRequestsForMigration)
    {
        NProto::TStorageServiceConfig config;
        config.SetMaxMigrationBandwidth(999'999'999);
        config.SetOptimizeVoidBuffersTransferForReadsEnabled(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;
        const auto migrationRangesPerDevice =
            blocksPerDevice * DefaultBlockSize / MigrationRangeSize;
        const auto totalRangesToMigrateCount = migrationRangesPerDevice * 2;
        const ui64 blockPerMigratedRange =
            MigrationRangeSize / DefaultBlockSize;

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2.5 * blocksPerDevice);

        volume.WaitReady();

        // We write the data to a part of the blocks. Some of the blocks remain
        // filled with zeros.
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        auto makeRange = [&](ui32 migrationRangeIndex,
                             ui32 blockInRangeIndex) -> TBlockRange64
        {
            Y_DEBUG_ABORT_UNLESS(blockInRangeIndex < blockPerMigratedRange);
            return TBlockRange64::MakeOneBlock(
                migrationRangeIndex * blockPerMigratedRange +
                blockInRangeIndex);
        };
        auto getRangeIndex = [&](ui64 startIndex) -> ui32
        {
            return startIndex / blockPerMigratedRange;
        };

        // Write to the first block of the first migration range
        volume.WriteBlocks(makeRange(0, 0), clientInfo.GetClientId(), 1);
        // write to last block of first migration range
        volume.WriteBlocks(
            makeRange(1, blockPerMigratedRange - 1),
            clientInfo.GetClientId(),
            2);
        // Write in the middle of the third migration range.
        volume.WriteBlocks(
            makeRange(2, blockPerMigratedRange / 2),
            clientInfo.GetClientId(),
            3);

        // Start the migration and check which blocks were copied and which ones
        // were simply zeroed.
        state->MigrationMode = EMigrationMode::InProgress;

        TMap<size_t, ETransferMethod> migratedRanges;
        auto watchZeroAndWriteRequests =
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
        {
            Y_UNUSED(runtime);

            if (event->GetTypeRewrite() == TEvService::EvWriteBlocksRequest) {
                auto* msg = event->Get<TEvService::TEvWriteBlocksRequest>();
                migratedRanges[getRangeIndex(msg->Record.GetStartIndex())] =
                    ETransferMethod::Write;
            }

            if (event->GetTypeRewrite() == TEvService::EvZeroBlocksRequest) {
                auto* msg = event->Get<TEvService::TEvZeroBlocksRequest>();
                migratedRanges[getRangeIndex(msg->Record.GetStartIndex())] =
                    ETransferMethod::Zero;
            }

            return false;
        };
        runtime->SetEventFilter(watchZeroAndWriteRequests);

        // reallocating disk
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvDiskRegistry::EvFinishMigrationRequest);
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        // Check used transfer methods.
        UNIT_ASSERT_VALUES_EQUAL(
            totalRangesToMigrateCount,
            migratedRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(ETransferMethod::Write, migratedRanges[0]);
        UNIT_ASSERT_VALUES_EQUAL(ETransferMethod::Write, migratedRanges[1]);
        UNIT_ASSERT_VALUES_EQUAL(ETransferMethod::Write, migratedRanges[2]);
        for (const auto& [migrationRangeIndex, method]: migratedRanges) {
            if (migrationRangeIndex > 2) {
                UNIT_ASSERT_VALUES_EQUAL(ETransferMethod::Zero, method);
            }
        }
    }

    Y_UNIT_TEST(ShouldRegularlyReacquireNonreplicatedDisks)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetClientRemountPeriod(2000);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        TVolumeClient writerClient(*runtime);
        TVolumeClient readerClient1(*runtime);
        TVolumeClient readerClient2(*runtime);

        volume.WaitReady();

        ui32 writerAcquireRequests = 0;
        ui32 readerAcquireRequests = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == TEvDiskRegistry::EvAcquireDiskRequest) {
                    auto* msg = event->Get<TEvDiskRegistry::TEvAcquireDiskRequest>();
                    if (msg->Record.GetAccessMode()
                            == NProto::VOLUME_ACCESS_READ_ONLY)
                    {
                        ++readerAcquireRequests;
                    } else {
                        ++writerAcquireRequests;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(writerAcquireRequests, 0);
        UNIT_ASSERT_VALUES_EQUAL(readerAcquireRequests, 0);

        auto writer = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        writerClient.AddClient(writer);

        UNIT_ASSERT_VALUES_EQUAL(writerAcquireRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(readerAcquireRequests, 0);

        auto reader1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            0);
        readerClient1.AddClient(reader1);

        auto reader2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            0);
        readerClient2.AddClient(reader2);

        UNIT_ASSERT_VALUES_EQUAL(writerAcquireRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(readerAcquireRequests, 2);

        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(writerAcquireRequests, 2);
        UNIT_ASSERT_VALUES_EQUAL(readerAcquireRequests, 4);

        readerClient1.RemoveClient(reader1.GetClientId());

        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(writerAcquireRequests, 3);
        UNIT_ASSERT_VALUES_EQUAL(readerAcquireRequests, 5);

        writerClient.RemoveClient(writer.GetClientId());
        readerClient2.RemoveClient(reader2.GetClientId());

        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(writerAcquireRequests, 3);
        UNIT_ASSERT_VALUES_EQUAL(readerAcquireRequests, 5);
    }

    Y_UNIT_TEST(ShouldPassAllParamsInAcquireDiskRequests)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetClientRemountPeriod(999999999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        volume.WaitReady();

        NProto::EVolumeAccessMode accessMode = NProto::VOLUME_ACCESS_READ_ONLY;
        ui64 mountSeqNumber = 0;
        ui32 volumeGeneration = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvDiskRegistry::EvAcquireDiskRequest: {
                        auto* msg = event->Get<TEvDiskRegistry::TEvAcquireDiskRequest>();

                        accessMode = msg->Record.GetAccessMode();
                        mountSeqNumber = msg->Record.GetMountSeqNumber();
                        volumeGeneration = msg->Record.GetVolumeGeneration();

                        break;
                    }

                    case TEvDiskRegistry::EvReleaseDiskRequest: {
                        auto* msg = event->Get<TEvDiskRegistry::TEvReleaseDiskRequest>();

                        volumeGeneration = msg->Record.GetVolumeGeneration();

                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        auto writer = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            1);
        volume.AddClient(writer);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(NProto::VOLUME_ACCESS_READ_WRITE),
            static_cast<int>(accessMode)
        );
        UNIT_ASSERT_VALUES_EQUAL(1, mountSeqNumber);
        UNIT_ASSERT_VALUES_EQUAL(2, volumeGeneration);

        auto reader = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            2);
        volume.AddClient(reader);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(NProto::VOLUME_ACCESS_READ_ONLY),
            static_cast<int>(accessMode)
        );
        UNIT_ASSERT_VALUES_EQUAL(2, mountSeqNumber);
        UNIT_ASSERT_VALUES_EQUAL(2, volumeGeneration);

        volumeGeneration = 0;

        volume.RemoveClient(reader.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL(2, volumeGeneration);
    }

    Y_UNIT_TEST(ShouldReacquireNonreplicatedDisksUponInvalidSessionErrorFromAgent)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetClientRemountPeriod(999999999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        volume.WaitReady();

        ui32 acquireRequests = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvDiskAgent::EvWriteDeviceBlocksRequest: {
                        auto response = std::make_unique<TEvDiskAgent::TEvWriteDeviceBlocksResponse>(
                            MakeError(E_BS_INVALID_SESSION, "invalid session")
                        );

                        runtime->Send(new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0, // flags
                            event->Cookie
                        ), 0);

                        return TTestActorRuntime::EEventAction::DROP;
                    }

                    case TEvDiskRegistry::EvAcquireDiskRequest: {
                        ++acquireRequests;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(0, acquireRequests);

        auto writer = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(writer);

        UNIT_ASSERT_VALUES_EQUAL(1, acquireRequests);

        volume.SendWriteBlocksRequest(
            TBlockRange64::MakeOneBlock(0),
            writer.GetClientId(),
            1);

        {
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(2, acquireRequests);
    }

    Y_UNIT_TEST(ShouldReleaseWriterForNonreplicatedDisksUponInvalidSessionErrorFromAgentDuringMigration)
    {
        auto state = MakeIntrusive<TDiskRegistryState>();
        state->MigrationMode = EMigrationMode::InProgress;
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetClientRemountPeriod(999999999);
        config.SetMaxMigrationBandwidth(999'999'999);
        auto runtime = PrepareTestActorRuntime(config, state);

        bool intercept = true;
        TString releaseClientId;
        TAutoPtr<IEventHandle> writeDeviceBlocks;

        auto replyError = [&] () {
            auto response = std::make_unique<TEvDiskAgent::TEvWriteDeviceBlocksResponse>(
                MakeError(E_BS_INVALID_SESSION, "invalid session")
            );

            runtime->Send(new IEventHandle(
                writeDeviceBlocks->Sender,
                writeDeviceBlocks->Recipient,
                response.release(),
                0, // flags
                writeDeviceBlocks->Cookie
            ), 0);
        };

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvDiskAgent::EvWriteDeviceBlocksRequest: {
                        if (intercept) {
                            writeDeviceBlocks = event.Release();

                            return TTestActorRuntime::EEventAction::DROP;
                        }

                        break;
                    }

                    case TEvDiskRegistry::EvReleaseDiskRequest: {
                        auto* msg =
                            event->Get<TEvDiskRegistry::TEvReleaseDiskRequest>();
                        UNIT_ASSERT(!releaseClientId);

                        releaseClientId = msg->Record.GetHeaders().GetClientId();

                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        volume.WaitReady();

        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT(writeDeviceBlocks);
        replyError();

        // timeout has not passed yet
        UNIT_ASSERT_VALUES_EQUAL("", releaseClientId);

        runtime->AdvanceCurrentTime(TDuration::Seconds(5));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT(writeDeviceBlocks);
        replyError();

        // timeout has passed, ReleaseDisk should've been sent
        UNIT_ASSERT_VALUES_EQUAL(AnyWriterClientId, releaseClientId);

        intercept = false;
        UNIT_ASSERT(writeDeviceBlocks);
        runtime->Send(writeDeviceBlocks.Release());
    }

    Y_UNIT_TEST(ShouldForwardRequestsToNonreplicatedPartitionNoAcquire)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(false);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());

        const auto& disk = state->Disks.at("vol0");
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());
        UNIT_ASSERT_VALUES_EQUAL("", disk.PoolName);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& volume = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, volume.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                volume.GetDevices(0).GetTransportId()
            );
        }
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);
        auto resp = volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());
        const auto& bufs = resp->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[0]);

        volume.RemoveClient(clientInfo.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL("", disk.WriterClientId);
        UNIT_ASSERT_VALUES_EQUAL(0, disk.ReaderClientIds.size());
    }

    Y_UNIT_TEST(ShouldForwardRequestsToNonreplicatedPartitionAfterResizeNoAcquire)
    {
        NProto::TStorageServiceConfig config;
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        const auto blocks =
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize;
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blocks
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
        }

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            2,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blocks * 2
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(2, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
        }

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& volume = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(2, volume.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                volume.GetDevices(0).GetTransportId()
            );
            UNIT_ASSERT_VALUES_EQUAL(
                "transport1",
                volume.GetDevices(1).GetTransportId()
            );
        }

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);
        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId());
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[0]);
        }

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(blocks * 2 - 1),
            clientInfo.GetClientId(),
            2);
        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeOneBlock(blocks * 2 - 1),
                clientInfo.GetClientId());
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(2), bufs[0]);
        }

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldProperlyProcessDiskAllocationRetriableError)
    {
        NMonitoring::TDynamicCountersPtr counters = new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto diskAllocationFailureCounter =
            counters->GetCounter("AppCriticalEvents/DiskAllocationFailure", true);

        NProto::TStorageServiceConfig config;
        auto state = MakeIntrusive<TDiskRegistryState>();
        state->CurrentErrorCode = E_REJECTED;
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.SendUpdateVolumeConfigRequest(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize,
            "fail"
        );

        {
            auto resp = volume.RecvUpdateVolumeConfigResponse();
            // schemeshard should get OK status since it's unable to abort this
            // disk creation tx and will simply kill itself with SIGABRT
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(NKikimrBlockStore::OK),
                static_cast<ui32>(resp->Record.GetStatus())
            );
            UNIT_ASSERT_VALUES_EQUAL(TestTabletId, resp->Record.GetOrigin());
            UNIT_ASSERT_VALUES_EQUAL(123, resp->Record.GetTxId());
        }

        volume.SendStatVolumeRequest();
        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEventRethrow<TEvService::TEvStatVolumeResponse>(
            handle,
            WaitTimeout
        );

        // partition should be offline due to disk allocation error, request postponed
        UNIT_ASSERT(!handle);

        // client addition should still work
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        // but volume ops should produce meaningful errors
        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId()
            );
            auto resp = volume.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, resp->GetStatus());
        }

        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1
            );
            auto resp = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, resp->GetStatus());
        }

        {
            volume.SendZeroBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId()
            );
            auto resp = volume.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, resp->GetStatus());
        }

        state->CurrentErrorCode = S_OK;
        // waiting for background reallocation
        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // after disk reallocation volume resets clients pipes
        // so we need to reestablish pipe again
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        volume.WaitReady();
        auto stat = volume.RecvStatVolumeResponse();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());

        // now requests should work
        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId()
            );
            auto resp = volume.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                resp->GetStatus(),
                resp->GetErrorReason()
            );
        }

        UNIT_ASSERT_VALUES_EQUAL(0, diskAllocationFailureCounter->Val());
    }

    Y_UNIT_TEST(ShouldRetryLocalDiskAllocationAfterTryAgain)
    {
        NProto::TStorageServiceConfig config;
        config.SetLocalDiskAsyncDeallocationEnabled(true);

        auto state = MakeIntrusive<TDiskRegistryState>();
        state->CurrentErrorCode = E_TRY_AGAIN;
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_LOCAL,
            DefaultDeviceBlockCount * DefaultDeviceBlockSize /
                DefaultBlockSize,
            "fail");

        auto assertWaitReadyTryAgain = [&]
        {
            volume.SendWaitReadyRequest();
            auto response = volume.RecvWaitReadyResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
        };

        assertWaitReadyTryAgain();

        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        assertWaitReadyTryAgain();

        volume.RebootTablet();
        volume.SendWaitReadyRequest();

        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        {
            auto response = volume.RecvWaitReadyResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
        }

        state->CurrentErrorCode = S_OK;
        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        volume.ReconnectPipe();
        volume.WaitReady();

        auto stat = volume.StatVolume();
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            stat->Record.GetVolume().GetDevices().size());
    }

    Y_UNIT_TEST(ShouldClearTryAgainAfterSuccessfulReallocation)
    {
        NProto::TStorageServiceConfig config;
        config.SetLocalDiskAsyncDeallocationEnabled(true);

        auto state = MakeIntrusive<TDiskRegistryState>();
        state->CurrentErrorCode = E_TRY_AGAIN;
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_LOCAL,
            DefaultDeviceBlockCount * DefaultDeviceBlockSize /
                DefaultBlockSize,
            "fail");

        volume.SendWaitReadyRequest();
        {
            auto response = volume.RecvWaitReadyResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
        }

        state->CurrentErrorCode = S_OK;
        volume.ReallocateDisk();
        volume.WaitReady();

        auto stat = volume.StatVolume();
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            stat->Record.GetVolume().GetDevices().size());
    }

    Y_UNIT_TEST(ShouldClearTryAgainAfterAllocationDuringUpdateVolumeConfig)
    {
        NProto::TStorageServiceConfig config;
        config.SetLocalDiskAsyncDeallocationEnabled(true);

        auto state = MakeIntrusive<TDiskRegistryState>();
        state->CurrentErrorCode = E_TRY_AGAIN;
        auto runtime = PrepareTestActorRuntime(config, state);

        const ui64 blockCount =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize /
            DefaultBlockSize;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_LOCAL,
            blockCount,
            "fail");

        volume.SendWaitReadyRequest();
        {
            auto response = volume.RecvWaitReadyResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
        }

        state->CurrentErrorCode = S_OK;
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            2,
            NCloud::NProto::STORAGE_MEDIA_SSD_LOCAL,
            blockCount,
            "fail");

        volume.WaitReady();

        auto stat = volume.StatVolume();
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            stat->Record.GetVolume().GetDevices().size());
    }

    Y_UNIT_TEST(ShouldTryToReallocateDiskAfterReboot)
    {
        NProto::TStorageServiceConfig config;
        auto state = MakeIntrusive<TDiskRegistryState>();
        state->CurrentErrorCode = E_BS_OUT_OF_SPACE;
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize,
            "fail"
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId()
            );
            auto resp = volume.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, resp->GetStatus());
        }

        volume.RebootTablet();

        state->CurrentErrorCode = S_OK;
        // waiting for background reallocation
        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        volume.WaitReady();
        volume.AddClient(clientInfo);
        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());

        // now requests should work
        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId()
            );
            auto resp = volume.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                resp->GetStatus(),
                resp->GetErrorReason()
            );
        }
    }

    Y_UNIT_TEST(ShouldProperlyProcessFatalDiskAllocationError)
    {
        NMonitoring::TDynamicCountersPtr counters = new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto diskAllocationFailureCounter =
            counters->GetCounter("AppCriticalEvents/DiskAllocationFailure", true);

        int criticalEvents = 0;

        for (const auto code: {E_BS_RESOURCE_EXHAUSTED, E_ARGUMENT, E_BS_DISK_ALLOCATION_FAILED}) {
            NProto::TStorageServiceConfig config;
            auto state = MakeIntrusive<TDiskRegistryState>();
            state->CurrentErrorCode = code;
            auto runtime = PrepareTestActorRuntime(config, state);

            TVolumeClient volume(*runtime);
            volume.UpdateVolumeConfig(
                0,
                0,
                0,
                0,
                false,
                1,
                NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize,
                "fail"
            );

            volume.SendWaitReadyRequest();
            {
                auto response = volume.RecvWaitReadyResponse();
                UNIT_ASSERT_VALUES_EQUAL(code, response->GetStatus());
            }

            if (code != E_BS_RESOURCE_EXHAUSTED) {
                ++criticalEvents;
            }
            UNIT_ASSERT_VALUES_EQUAL(criticalEvents, diskAllocationFailureCounter->Val());
        }
    }

    Y_UNIT_TEST(ShouldStatVolumeWithoutPartitionReadiness)
    {
        NProto::TStorageServiceConfig config;
        auto state = MakeIntrusive<TDiskRegistryState>();
        state->CurrentErrorCode = E_BS_RESOURCE_EXHAUSTED;
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize,
            "fail"
        );

        {
            NProto::TVolumeClientInfo info;
            info.SetClientId("c");
            info.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
            info.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);
            volume.AddClient(info);
        }

        volume.SendStatVolumeRequest(
            TString(),          // clientId
            TVector<TString>(), // storageConfigFields
            true                // noPartition
        );

        {
            auto response = volume.RecvStatVolumeResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
            const auto& clients = response->Record.GetClients();
            UNIT_ASSERT_VALUES_EQUAL(1, clients.size());
            UNIT_ASSERT_VALUES_EQUAL("c", clients[0].GetClientId());
        }
    }

    Y_UNIT_TEST(ShouldForwardRequestsToMirroredPartition)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024
        );

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        const auto& replicas = stat->Record.GetVolume().GetReplicas();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());

        UNIT_ASSERT_VALUES_EQUAL(2, replicas.size());
        UNIT_ASSERT_VALUES_EQUAL(1, replicas[0].DevicesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "transport1",
            replicas[0].GetDevices(0).GetTransportId());
        UNIT_ASSERT_VALUES_EQUAL(1, replicas[1].DevicesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "transport2",
            replicas[1].GetDevices(0).GetTransportId());

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& v = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, v.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                v.GetDevices(0).GetTransportId()
            );

            UNIT_ASSERT_VALUES_EQUAL(2, v.ReplicasSize());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(0).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport1",
                v.GetReplicas(0).GetDevices(0).GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(1).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2",
                v.GetReplicas(1).GetDevices(0).GetTransportId());
        }

        ui64 writeRequests = 0;

        auto obs = [&] (TAutoPtr<IEventHandle>& event) {
            if (event->Recipient == MakeStorageStatsServiceId()
                    && event->GetTypeRewrite() == TEvStatsService::EvVolumePartCounters)
            {
                auto* msg = event->Get<TEvStatsService::TEvVolumePartCounters>();

                writeRequests +=
                    msg->DiskCounters->RequestCounters.WriteBlocks.Count;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        runtime->SetObserverFunc(obs);

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);

        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(3, writeRequests);

        auto resp = volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());
        const auto& bufs = resp->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[0]);

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldNotReadFromFreshDevices)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        state->DeviceReplacementUUIDs = {"uuid1"};
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 1;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2,
            1024
        );

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& v = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, v.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", v.GetDevices(0).GetDeviceUUID());

            UNIT_ASSERT_VALUES_EQUAL(1, v.ReplicasSize());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(0).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "uuid1",
                v.GetReplicas(0).GetDevices(0).GetDeviceUUID());
        }

        auto writeToAgent = [&] (char c, const TString& deviceId) {
            auto diskAgentActorId = MakeDiskAgentServiceId(runtime->GetNodeId());
            auto sender = runtime->AllocateEdgeActor();

            auto request =
                std::make_unique<TEvDiskAgent::TEvWriteDeviceBlocksRequest>();

            request->Record.SetStartIndex(0);
            *request->Record.MutableBlocks()->AddBuffers() = GetBlockContent(c);
            request->Record.SetBlockSize(4_KB);
            request->Record.SetDeviceUUID(deviceId);

            runtime->Send(new IEventHandle(
                diskAgentActorId,
                sender,
                request.release()));

            runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
        };

        writeToAgent('A', "uuid0");

#define TEST_READ(c) {                                                         \
            auto resp = volume.ReadBlocks(                                     \
                TBlockRange64::MakeOneBlock(0),                                \
                clientInfo.GetClientId());                                     \
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();          \
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());                          \
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(c), bufs[0]);             \
        }                                                                      \
// TEST_READ

        TEST_READ('A');
        TEST_READ('A');

        state->DeviceReplacementUUIDs = {"uuid0"};
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();
        volume.AddClient(clientInfo);

        writeToAgent('B', "uuid1");

        TEST_READ('B');
        TEST_READ('B');

        volume.RebootTablet();
        volume.WaitReady();
        volume.AddClient(clientInfo);

        TEST_READ('B');
        TEST_READ('B');

        auto stat = volume.StatVolume();
        const auto& v = stat->Record.GetVolume();
        UNIT_ASSERT_VALUES_EQUAL(1, v.FreshDeviceIdsSize());
        UNIT_ASSERT_VALUES_EQUAL("uuid0", v.GetFreshDeviceIds(0));

        volume.RemoveClient(clientInfo.GetClientId());

#undef TEST_READ
    }

    void DoShouldFillRequestIdInDeviceBlocksRequest(bool encrypted)
    {
        NProto::TStorageServiceConfig config;
        config.SetAssignIdToWriteAndZeroRequestsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize,
            "vol0",
            "cloud",
            "folder",
            1,    // partition count
            0,    // blocksPerStripe
            "",   // tags
            "",   // baseDiskId
            "",   // baseDiskCheckpointId
            encrypted ? NProto::EEncryptionMode::NO_ENCRYPTION
                      : NProto::EEncryptionMode::ENCRYPTION_AES_XTS);

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        ui64 writeRequestId = 0;
        ui64 zeroRequestId = 0;
        auto checkDeviceRequest = [&](TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() ==
                TEvDiskAgent::EvWriteDeviceBlocksRequest)
            {
                auto* msg =
                    event->Get<TEvDiskAgent::TEvWriteDeviceBlocksRequest>();
                UNIT_ASSERT_VALUES_EQUAL(0, writeRequestId);
                writeRequestId = msg->Record.GetVolumeRequestId();
            }
            if (event->GetTypeRewrite() ==
                TEvDiskAgent::EvZeroDeviceBlocksRequest)
            {
                auto* msg =
                    event->Get<TEvDiskAgent::TEvZeroDeviceBlocksRequest>();
                UNIT_ASSERT_VALUES_EQUAL(0, zeroRequestId);
                zeroRequestId = msg->Record.GetVolumeRequestId();
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        };
        runtime->SetObserverFunc(checkDeviceRequest);

        volume.WriteBlocks(GetBlockRangeById(0), clientInfo.GetClientId(), 's');
        volume.ZeroBlocks(GetBlockRangeById(0), clientInfo.GetClientId());

        UNIT_ASSERT_VALUES_UNEQUAL(0, writeRequestId);
        UNIT_ASSERT_VALUES_UNEQUAL(0, zeroRequestId);
        UNIT_ASSERT_GT(zeroRequestId, writeRequestId);

        // Reboot tablet and check the generation.
        writeRequestId = zeroRequestId = 0;
        volume.RebootTablet();
        volume.WaitReady();

        volume.WriteBlocks(GetBlockRangeById(0), clientInfo.GetClientId(), 's');
        volume.ZeroBlocks(GetBlockRangeById(0), clientInfo.GetClientId());

        UNIT_ASSERT_LT(
            0,
            TCompositeId::FromRaw(writeRequestId).GetGeneration());
        UNIT_ASSERT_LT(0, TCompositeId::FromRaw(zeroRequestId).GetGeneration());
        UNIT_ASSERT_LE(0, TCompositeId::FromRaw(writeRequestId).GetRequestId());
        UNIT_ASSERT_LE(0, TCompositeId::FromRaw(zeroRequestId).GetRequestId());
    }

    Y_UNIT_TEST(ShouldFillRequestIdInDeviceBlocksRequest)
    {
       DoShouldFillRequestIdInDeviceBlocksRequest(false);
    }

    Y_UNIT_TEST(ShouldFillRequestIdInDeviceBlocksRequestForEncrypted)
    {
       DoShouldFillRequestIdInDeviceBlocksRequest(true);
    }

    Y_UNIT_TEST(ShouldReportMigrationProgressForReplicatingMirroredDisk)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        state->DeviceReplacementUUIDs = {"uuid1"};
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 1;
        const ui64 volumeBlockCount = 1024;
        const ui64 migratedBlockCount = 512;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2,
            volumeBlockCount
        );

        volume.WaitReady();

        ui32 migrationProgressCounter = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->Recipient == MakeStorageStatsServiceId()
                    && event->GetTypeRewrite() == TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg = event->Get<TEvStatsService::TEvVolumeSelfCounters>();
                    migrationProgressCounter =
                        msg->VolumeSelfCounters->Simple.MigrationProgress.Value;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.SendToPipe(std::make_unique<TEvVolume::TEvUpdateMigrationState>(
            migratedBlockCount,
            volumeBlockCount - migratedBlockCount));
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>()
        );
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(50, migrationProgressCounter);

        state->DeviceReplacementUUIDs = {};
        volume.ReallocateDisk();
        volume.ReconnectPipe();
        volume.WaitReady();

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>()
        );
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(0, migrationProgressCounter);
    }

    Y_UNIT_TEST(ShouldWaitReady)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();
    }

    Y_UNIT_TEST(ShouldForwardRequests)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        volume.StatVolume();
    }

    Y_UNIT_TEST(ShouldRebootDeadPartitions)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);

        TActorId partActorId;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == TEvPartition::EvWaitReadyResponse) {
                    UNIT_ASSERT(!partActorId);
                    partActorId = event->Sender;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        volume.UpdateVolumeConfig();
        volume.WaitReady();

        UNIT_ASSERT(partActorId);

        auto sender = runtime->AllocateEdgeActor();
        runtime->Send(
            new IEventHandle(partActorId, sender, new TEvents::TEvPoisonPill()));

        partActorId = {};

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvPartition::EvWaitReadyResponse);
        runtime->DispatchEvents(options);

        UNIT_ASSERT(partActorId);
        volume.StatVolume();
    }

    Y_UNIT_TEST(ShouldPersistAddedAndRemovedClients)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        TVolumeClient client1(*runtime);
        TVolumeClient client2(*runtime);
        TVolumeClient client3(*runtime);

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            0);

        auto clientInfo3 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            0);

        client1.AddClient(clientInfo1);
        client2.AddClient(clientInfo2);
        client3.AddClient(clientInfo3);

        client1.RemoveClient(clientInfo1.GetClientId());

        volume.RebootTablet();
        volume.WaitReady();

        client1.ReconnectPipe();
        client1.AddClient(clientInfo1);

        {
            client2.ReconnectPipe();
            auto response = client2.AddClient(clientInfo2);
            UNIT_ASSERT(!FAILED(response->GetStatus()));
        }

        {
            client3.ReconnectPipe();
            auto response = client3.AddClient(clientInfo3);
            UNIT_ASSERT(!FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldRemoveInactiveClients)
    {
        auto unmountClientsTimeout = TDuration::Seconds(9);
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetClientRemountPeriod(unmountClientsTimeout.MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(unmountClientsTimeout.MilliSeconds());
        auto runtime = PrepareTestActorRuntime(storageServiceConfig);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);
        volume.RebootTablet();

        volume.WaitReady();

        auto secondClientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        // Immediate add second client request should fail
        // as the first client hasn't timed out yet
        volume.SendAddClientRequest(secondClientInfo);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        runtime->UpdateCurrentTime(runtime->GetCurrentTime() + unmountClientsTimeout);

        // Now should be able to add the second client as the first client timed
        // out
        volume.AddClient(secondClientInfo);
    }

    Y_UNIT_TEST(ShouldRejectReadWriteRequestsFromUnaccountedClients)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetClientRemountPeriod(TDuration::Seconds(10).MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(TDuration::Seconds(10).MilliSeconds());

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        auto range = TBlockRange64::WithLength(0, 1);

        {
            auto request = volume.CreateReadBlocksRequest(
                range,
                clientInfo.GetClientId()
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvReadBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_BS_INVALID_SESSION);
        }

        {
            auto request = volume.CreateWriteBlocksRequest(
                range,
                clientInfo.GetClientId(),
                char(1)
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_BS_INVALID_SESSION);
        }

        {
            auto request = volume.CreateZeroBlocksRequest(
                range,
                clientInfo.GetClientId()
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvZeroBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_BS_INVALID_SESSION);
        }
    }

    Y_UNIT_TEST(ShouldRejectWriteRequestsFromClientsAddedWithReadOnlyAccess)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetClientRemountPeriod(TDuration::Seconds(10).MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(TDuration::Seconds(10).MilliSeconds());

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        auto range = TBlockRange64::WithLength(0, 1);

        {
            auto request = volume.CreateReadBlocksRequest(
                range,
                clientInfo.GetClientId()
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvReadBlocksResponse>();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        {
            auto request = volume.CreateWriteBlocksRequest(
                range,
                clientInfo.GetClientId(),
                char(1)
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_ARGUMENT);
        }

        {
            auto request = volume.CreateZeroBlocksRequest(
                range,
                clientInfo.GetClientId()
            );
            request->Record.MutableHeaders()->SetClientId(clientInfo.GetClientId());

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvZeroBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_ARGUMENT);
        }
    }

    Y_UNIT_TEST(ShouldRejectReadWriteRequestsWhilePartitionsAreNotReady)
    {
        auto runtime = PrepareTestActorRuntime();

        runtime->SetObserverFunc([] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvWaitReadyResponse: {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        auto range = TBlockRange64::WithLength(0, 1);

        {
            auto request = volume.CreateReadBlocksRequest(
                range,
                clientInfo.GetClientId()
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvReadBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_REJECTED);
            UNIT_ASSERT(response->GetErrorReason().Contains("not ready"));
        }

        {
            auto request = volume.CreateWriteBlocksRequest(
                range,
                clientInfo.GetClientId(),
                char(1)
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_REJECTED);
            UNIT_ASSERT(response->GetErrorReason().Contains("not ready"));
        }

        {
            auto request = volume.CreateZeroBlocksRequest(
                range,
                clientInfo.GetClientId()
            );
            request->Record.MutableHeaders()->SetClientId(clientInfo.GetClientId());

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvService::TEvZeroBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_REJECTED);
            UNIT_ASSERT(response->GetErrorReason().Contains("not ready"));
        }
    }

    Y_UNIT_TEST(ShouldntThrottleIfThrottlingEnabledFlagIsNotSet)
    {
#define DO_TEST(mainConfFlag, volumeConfFlag, isSsd) {                      \
        NProto::TStorageServiceConfig config;                               \
        if (isSsd) {                                                        \
            config.SetThrottlingEnabledSSD(mainConfFlag);                   \
            config.SetThrottlingEnabled(true);                              \
        } else {                                                            \
            config.SetThrottlingEnabledSSD(true);                           \
            config.SetThrottlingEnabled(mainConfFlag);                      \
        }                                                                   \
        auto runtime = PrepareTestActorRuntime(config);                     \
                                                                            \
        TVolumeClient volume(*runtime);                                     \
        volume.UpdateVolumeConfig(                                          \
            DefaultBlockSize,                                               \
            1,                                                              \
            200,                                                            \
            DefaultBlockSize * 3,                                           \
            volumeConfFlag,                                                 \
            1,                                                              \
            isSsd                                                           \
            ? NCloud::NProto::STORAGE_MEDIA_SSD                             \
            : NCloud::NProto::STORAGE_MEDIA_HYBRID                          \
        );                                                                  \
        volume.WaitReady();                                                 \
        auto clientInfo = CreateVolumeClientInfo(                           \
            NProto::VOLUME_ACCESS_READ_WRITE,                               \
            NProto::VOLUME_MOUNT_LOCAL,                                     \
            0);                                                             \
        volume.AddClient(clientInfo);                                       \
                                                                            \
        const auto tenBlocks = TBlockRange64::WithLength(0, 10);            \
        volume.ReadBlocks(tenBlocks, clientInfo.GetClientId());             \
        volume.WriteBlocks(tenBlocks, clientInfo.GetClientId());            \
        volume.DescribeBlocks(tenBlocks, clientInfo.GetClientId());         \
} // DO_TEST

        DO_TEST(false, false, false);
        DO_TEST(true, false, false);
        DO_TEST(false, true, false);
        DO_TEST(false, false, true);
        DO_TEST(true, false, true);
        DO_TEST(false, true, true);

#undef DO_TEST
    }

    struct TThrottledVolumeTestEnv
    {
        std::unique_ptr<TTestActorRuntime> Runtime;
        std::unique_ptr<TVolumeClient> Volume;

        TThrottledVolumeTestEnv(
            ui32 postponedWeightMultiplier,
            NCloud::NProto::EStorageMediaKind mediaKind
                = NCloud::NProto::STORAGE_MEDIA_HYBRID,
            TDuration maxThrottlerDelay = TDuration::Seconds(25),
            bool diskSpaceScoreThrottlingEnabled = false)
        {
            NProto::TStorageServiceConfig config;
            config.SetThrottlingEnabled(true);
            config.SetThrottlingEnabledSSD(true);
            config.SetMaxThrottlerDelay(maxThrottlerDelay.MilliSeconds());
            config.SetDiskSpaceScoreThrottlingEnabled(
                diskSpaceScoreThrottlingEnabled);
            Runtime = PrepareTestActorRuntime(config);

            Volume.reset(new TVolumeClient(*Runtime));
            // we need to multiply all rates to take iops-bandwidth dependency
            // into account
            Volume->UpdateVolumeConfig(
                2 * DefaultBlockSize,
                2,
                100,
                DefaultBlockSize * postponedWeightMultiplier,
                true,
                1,
                mediaKind
            );
            Volume->WaitReady();
        }

        TThrottledVolumeTestEnv(
            ui32 throttlerStateWriteIntervalMilliseconds,
            ui32 boostTimeMilliseconds,
            ui32 boostPercentage,
            NCloud::NProto::EStorageMediaKind mediaKind,
            NProto::TShapingThrottlerConfig shapingThrottlerConfig)
        {
            NProto::TStorageServiceConfig config;
            config.SetThrottlingEnabled(true);
            config.SetThrottlingEnabledSSD(true);
            config.SetThrottlerStateWriteInterval(throttlerStateWriteIntervalMilliseconds);
            config.SetMaxThrottlerDelay(TDuration::Seconds(25).MilliSeconds());
            *config.MutableShapingThrottlerConfig() = std::move(shapingThrottlerConfig);
            Runtime = PrepareTestActorRuntime(config);

            Volume = std::make_unique<TVolumeClient>(*Runtime);
            auto request = Volume->CreateUpdateVolumeConfigRequest(
                DefaultBlockSize,
                1,
                100,
                DefaultBlockSize,
                true,
                1,
                mediaKind
            );
            request->Record.MutableVolumeConfig()->SetPerformanceProfileBoostTime(boostTimeMilliseconds);
            request->Record.MutableVolumeConfig()->SetPerformanceProfileBoostPercentage(boostPercentage);
            Volume->SendToPipe(std::move(request));
            auto response = Volume->RecvUpdateVolumeConfigResponse();
            UNIT_ASSERT_C(
                response->Record.GetStatus() == NKikimrBlockStore::OK,
                "Unexpected status: " <<
                NKikimrBlockStore::EStatus_Name(response->Record.GetStatus()));
            Volume->WaitReady();
        }
    };

    static std::unique_ptr<TTestActorRuntime> PrepareCheckRangeTestActorRuntime(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto state = MakeIntrusive<TDiskRegistryState>();
        if (mediaKind == NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2) {
            state->ReplicaCount = 1;
        } else if (mediaKind == NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3) {
            state->ReplicaCount = 2;
        }

        return PrepareTestActorRuntime({}, state, {});
    }

    static void DoTestShouldCommonCheckRange(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        constexpr ui32 DiskSize = 8192;
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, DiskSize);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(0, 1024),
            clientInfo.GetClientId(),
            1);
        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(576, 3073),
            clientInfo.GetClientId(),
            42);

        const auto checkRange = [&](ui32 startIndex, ui32 size)
        {
            volume.SendCheckRangeRequest("disk-id", startIndex, size);
            auto response =
                volume.RecvCheckRangeResponse(TDuration::Seconds(1));
            const auto& record = response->Record;

            TString extendedMsg = TStringBuilder()
                                  << "startIndex: " << startIndex
                                  << ", size: " << size;
            UNIT_ASSERT_VALUES_EQUAL_C(
                false,
                HasError(record.error()),
                TStringBuilder() << extendedMsg
                                 << ". Error:" << FormatError(record.error()));
            UNIT_ASSERT_VALUES_EQUAL_C(
                size,
                record.GetDiskChecksums().DataSize(),
                extendedMsg);
        };

        checkRange(0, 1);
        checkRange(0, 1024);
        checkRange(1024, 512);
        checkRange(1, 1);
        checkRange(1000, 1000);
    }

    static void DoTestShouldCheckRangeWithBrokenBlocks(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, 8192);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(0, 1023),
            clientInfo.GetClientId(),
            42);

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvService::EvReadBlocksLocalResponse: {
                        using TEv = TEvService::TEvReadBlocksLocalResponse;

                        auto response = std::make_unique<TEv>(
                            MakeError(E_IO, "block is broken"));

                        runtime->Send(
                            new IEventHandle(
                                event->Recipient,
                                event->Sender,
                                response.release(),
                                0,   // flags
                                event->Cookie),
                            0);

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    default:
                        break;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        const auto checkRange = [&](ui32 startIndex, ui32 size)
        {
            volume.SendCheckRangeRequest("disk-id", startIndex, size);
            auto response =
                volume.RecvCheckRangeResponse(TDuration::Seconds(1));
            const auto& record = response->Record;

            TString extendedMsg = TStringBuilder()
                                  << "startIndex: " << startIndex
                                  << ", size: " << size;
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_IO,
                record.GetError().code(),
                extendedMsg);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_IO,
                response->GetStatus(),
                extendedMsg);
        };

        checkRange(0, 1024);
        checkRange(1, 1);
        checkRange(1024, 512);
    }

    static void DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, 8192);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.SendCheckRangeRequest("disk-id", 0, 1024);
        auto response = volume.RecvCheckRangeResponse(TDuration::Seconds(3));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->Record.GetError().GetCode());
    }

    static void DoTestShouldntCheckRangeWithBigBlockCount(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, 8192);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(0, 1023),
            clientInfo.GetClientId(),
            42);

        volume.SendCheckRangeRequest("disk-id", 0, 1024 + 1);
        auto response = volume.RecvCheckRangeResponse(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
    }

    static void DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, 8192);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(0, 1023),
            clientInfo.GetClientId(),
            42);

        volume.SendCheckRangeRequest("disk-id", 0, 99);
        auto response1 = volume.RecvCheckRangeResponse(TDuration::Seconds(5));
        bool resp1NotNull = response1 != nullptr;
        UNIT_ASSERT_VALUES_EQUAL(resp1NotNull, true);
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            response1->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            response1->Record.GetError().GetCode());
        const auto& record1 = response1->Record;

        volume.SendCheckRangeRequest("disk-id", 100, 99);
        auto response2 = volume.RecvCheckRangeResponse(TDuration::Seconds(5));
        bool resp2NotNull = response2 != nullptr;
        UNIT_ASSERT_VALUES_EQUAL(resp2NotNull, true);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response2->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response2->Record.GetError().GetCode());
        const auto& record2 = response2->Record;

        const auto& checksums1 = record1.GetDiskChecksums().GetData();
        const auto& checksums2 = record2.GetDiskChecksums().GetData();

        ASSERT_VECTORS_EQUAL(
            TVector<ui32>(checksums1.begin(), checksums1.end()),
            TVector<ui32>(checksums2.begin(), checksums2.end()));
    }

    static void DoTestShouldGetDifferentChecksumsWhileCheckRange(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, 8192);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(0, 1023),
            clientInfo.GetClientId(),
            42);
        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(1024, 2047),
            clientInfo.GetClientId(),
            77);

        volume.SendCheckRangeRequest("disk-id", 0, 1024);
        auto response1 = volume.RecvCheckRangeResponse(TDuration::Seconds(5));
        bool resp1NotNull = response1 != nullptr;
        UNIT_ASSERT_VALUES_EQUAL(resp1NotNull, true);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response1->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response1->Record.GetError().GetCode());
        const auto& record1 = response1->Record;

        volume.SendCheckRangeRequest("disk-id", 1024, 1024);
        auto response2 = volume.RecvCheckRangeResponse(TDuration::Seconds(5));
        bool resp2NotNull = response2 != nullptr;
        UNIT_ASSERT_VALUES_EQUAL(resp2NotNull, true);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response2->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response2->Record.GetError().GetCode());
        const auto& record2 = response2->Record;

        const auto& checksums1 = record1.GetDiskChecksums().GetData();
        const auto& checksums2 = record2.GetDiskChecksums().GetData();

        UNIT_ASSERT_VALUES_EQUAL(checksums1.size(), checksums2.size());

        ui32 differentChecksums = 0;
        for (int i = 0; i < checksums1.size(); ++i) {
            if (checksums1.at(i) != checksums2.at(i)) {
                ++differentChecksums;
            }
        }

        UNIT_ASSERT_VALUES_UNEQUAL(differentChecksums, 0);
    }

    static void DoTestShouldCheckRangeChecksumAlgorithm(
        NCloud::NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareCheckRangeTestActorRuntime(mediaKind);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 1, mediaKind, 8192);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        const TVector<TString> blocks{
            GetBlockContent('A'),
            GetBlockContent('B'),
            GetBlockContent('C'),
            GetBlockContent('A'),
            GetBlockContent('B'),
            GetBlockContent('C'),
        };

        TVector<ui32> expectedChecksum(blocks.size());

        for (size_t i = 0; i != blocks.size(); ++i) {
            expectedChecksum[i] =
                TBlockChecksum{}.Extend(blocks[i].data(), blocks[i].size());

            volume.WriteBlocks(
                TBlockRange64::MakeOneBlock(i),
                clientInfo.GetClientId(),
                blocks[i]);
        }

        auto response = volume.CheckRange("disk-id", 0, blocks.size());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->Record.GetError().GetCode());
        const auto& record = response->Record;

        UNIT_ASSERT_VALUES_EQUAL(
            expectedChecksum.size(),
            record.GetDiskChecksums().DataSize());

        for (size_t i = 0; i != blocks.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                expectedChecksum[i],
                record.GetDiskChecksums().GetData(i));
        }
    }

    static NProto::TVolumeClientInfo CreateMultipartitionCheckRangeVolume(
        TVolumeClient& volume)
    {
        volume.UpdateVolumeConfig(
            0,                                   // maxBandwidth
            0,                                   // maxIops
            0,                                   // burstPercentage
            0,                                   // maxPostponedWeight
            false,                               // throttlingEnabled
            1,                                   // version
            NCloud::NProto::STORAGE_MEDIA_HDD,   // mediaKind
            1024,                                // block count per partition
            "vol0",                              // diskId
            "cloud",                             // cloudId
            "folder",                            // folderId
            2,                                   // partitions count
            4                                    // blocksPerStripe
        );
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        return clientInfo;
    }

    static void DoTestShouldCheckRangeOfMultipartitionVolume(
        ui32 startIndex,
        ui32 blocksCount)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);
        const auto clientInfo = CreateMultipartitionCheckRangeVolume(volume);

        TVector<ui32> blockChecksums;
        for (ui32 i = 0; i < 16; ++i) {
            const auto content = GetBlockContent(static_cast<char>('a' + i));
            volume.WriteBlocks(
                TBlockRange64::MakeOneBlock(i),
                clientInfo.GetClientId(),
                content);
            blockChecksums.push_back(
                TBlockChecksum{}.Extend(content.data(), content.size()));
        }

        const auto response =
            volume.CheckRange("vol0", startIndex, blocksCount);

        const auto& checksums = response->Record.GetDiskChecksums().GetData();
        ASSERT_VECTORS_EQUAL(
            TVector<ui32>(
                blockChecksums.begin() + startIndex,
                blockChecksums.begin() + startIndex + blocksCount),
            TVector<ui32>(checksums.begin(), checksums.end()));
    }

    static void DoTestShouldCheckRangeWithUndeliveredPartitionRequest(
        ui32 deliveredPartitionStatus,
        ui32 expectedStatus)
    {
        constexpr ui32 StartIndex = 2;
        constexpr ui32 BlocksCount = 9;

        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);
        CreateMultipartitionCheckRangeVolume(volume);

        TActorId requestActorId;
        TAutoPtr<IEventHandle> undeliveredRequest;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                // Only the requests to partitions cover a part of the range.
                const bool isPartitionRequest =
                    event->GetTypeRewrite() == TEvVolume::EvCheckRangeRequest &&
                    event->Get<TEvVolume::TEvCheckRangeRequest>()
                            ->Record.GetBlocksCount() < BlocksCount;
                if (isPartitionRequest && !requestActorId) {
                    requestActorId = event->Sender;
                    undeliveredRequest = std::move(event);
                    return true;
                }

                const bool isPartitionResponse =
                    event->GetTypeRewrite() ==
                        TEvVolume::EvCheckRangeResponse &&
                    event->Recipient == requestActorId;
                if (!isPartitionResponse) {
                    return false;
                }

                if (FAILED(deliveredPartitionStatus)) {
                    auto& record =
                        event->Get<TEvVolume::TEvCheckRangeResponse>()->Record;
                    record.ClearDiskChecksums();
                    *record.MutableError() = MakeError(
                        deliveredPartitionStatus,
                        "partition failure");
                }

                // Scheduling makes the undelivery arrive after this response.
                runtime->Schedule(
                    IEventHandle::ForwardOnNondelivery(
                        std::move(undeliveredRequest),
                        TEvents::TEvUndelivered::ReasonActorUnknown),
                    TDuration::MilliSeconds(1));
                return false;
            });

        volume.SendCheckRangeRequest("vol0", StartIndex, BlocksCount);
        const auto response = volume.RecvCheckRangeResponse();

        UNIT_ASSERT(!undeliveredRequest);
        UNIT_ASSERT_VALUES_EQUAL_C(
            expectedStatus,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(!response->Record.HasDiskChecksums());
    }

    ///////

    void DoTestShouldThrottleSomeOps(
        NCloud::NProto::EStorageMediaKind mediaKind,
        bool diskSpaceScoreThrottlingEnabled)
    {
        TThrottledVolumeTestEnv env(
            5,
            mediaKind,
            TDuration::Seconds(25),
            diskSpaceScoreThrottlingEnabled);
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        // due to the dependency between iops and bandwidth, one block is
        // exactly 2 times cheaper than three blocks and exactly 3 times
        // cheaper than five blocks
        const auto oneBlock = TBlockRange64::MakeOneBlock(0);
        const auto twoBlocks = TBlockRange64::WithLength(0, 2);
        const auto threeBlocks = TBlockRange64::WithLength(0, 3);
        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        const auto describeBlocksCode =
            mediaKind == NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED
            ? E_NOT_IMPLEMENTED : S_OK;

        // 0. testing that at 1rps nothing is throttled
        for (size_t i = 0; i < 10; ++i) {
            TICK(runtime);
            volume.SendReadBlocksRequest(oneBlock, clientInfo.GetClientId());
            TEST_QUICK_RESPONSE(runtime, ReadBlocks, S_OK);

            TICK(runtime);
            volume.SendWriteBlocksRequest(oneBlock, clientInfo.GetClientId());
            TEST_QUICK_RESPONSE(runtime, WriteBlocks, S_OK);

            TICK(runtime);
            // here and later Describe requests are doubled since their
            // throttling ignores request size => oneBlock Describe requests
            // are 2 times more 'light' than Read/Write requests
            volume.SendDescribeBlocksRequest(twoBlocks, clientInfo.GetClientId(), 1);
            TEST_QUICK_RESPONSE_VOLUME_EVENT(
                runtime,
                DescribeBlocks,
                describeBlocksCode
            );
            volume.SendDescribeBlocksRequest(twoBlocks, clientInfo.GetClientId(), 1);
            TEST_QUICK_RESPONSE_VOLUME_EVENT(
                runtime,
                DescribeBlocks,
                describeBlocksCode
            );
        }

        // 1. testing that excess requests are postponed
        for (ui32 i = 0; i < 19; ++i) { // 1 non-write request occupies 1KiB in queue
            volume.SendReadBlocksRequest(oneBlock, clientInfo.GetClientId());
            TEST_NO_RESPONSE(runtime, ReadBlocks);
        }

        volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 1);
        TEST_NO_RESPONSE_VOLUME_EVENT(runtime, DescribeBlocks);

        // testing that DescribeBlocks requests with zero BlocksCountToRead are
        // not affected by limits
        volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 0);
        TEST_QUICK_RESPONSE_VOLUME_EVENT(
            runtime,
            DescribeBlocks,
            describeBlocksCode
        );

        // 2. testing that we start rejecting requests after our postponed limit saturates
        volume.SendReadBlocksRequest(twoBlocks, clientInfo.GetClientId());
        TEST_QUICK_RESPONSE(runtime, ReadBlocks, E_BS_THROTTLED);

        volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 1);
        TEST_QUICK_RESPONSE_VOLUME_EVENT(runtime, DescribeBlocks, E_BS_THROTTLED);
        // testing that DescribeBlocks requests with zero BlocksCountToRead are
        // not affected by limits
        volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 0);
        TEST_QUICK_RESPONSE_VOLUME_EVENT(
            runtime,
            DescribeBlocks,
            describeBlocksCode
        );

        // 3. testing that after some time passes our postponed requests are successfully processed
        // test actor runtime will automatically advance the timer for us
        for (ui32 i = 0; i < 19; ++i) {
            TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);
        }

        TEST_RESPONSE_VOLUME_EVENT(
            volume,
            DescribeBlocks,
            describeBlocksCode,
            WaitTimeout
        );

        // 4. testing that bursts actually work
        TICK(runtime);
        TICK(runtime);
        volume.SendReadBlocksRequest(threeBlocks, clientInfo.GetClientId());
        TEST_QUICK_RESPONSE(runtime, ReadBlocks, S_OK);
        volume.SendReadBlocksRequest(oneBlock, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);

        // 5. requests of any size should work, but not immediately (TODO: test precise timings)
        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_NO_RESPONSE(runtime, ReadBlocks);
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);

        // testing backpressure effects
        TICK(runtime);
        TICK(runtime);
        volume.SendReadBlocksRequest(threeBlocks, clientInfo.GetClientId()); // spending current budget
        TEST_QUICK_RESPONSE(runtime, ReadBlocks, S_OK);
        volume.SendToPipe(volume.CreateBackpressureReport({3, 0, 0, 0}));
        TICK(runtime);
        TICK(runtime);
        volume.SendReadBlocksRequest(threeBlocks, clientInfo.GetClientId());
        TEST_QUICK_RESPONSE(runtime, ReadBlocks, S_OK); // reads should not be affected by backpressure
        TICK(runtime);
        TICK(runtime);
        volume.SendWriteBlocksRequest(oneBlock, clientInfo.GetClientId());
        TEST_NO_RESPONSE(runtime, WriteBlocks); // but writes should
        TEST_RESPONSE(volume, WriteBlocks, S_OK, WaitTimeout);

        volume.SendToPipe(volume.CreateBackpressureReport({0, 0, 3, 0}));
        TICK(runtime);
        TICK(runtime);
        volume.SendWriteBlocksRequest(oneBlock, clientInfo.GetClientId());
        if (diskSpaceScoreThrottlingEnabled) {
            TEST_NO_RESPONSE(runtime, WriteBlocks);
            TEST_RESPONSE(volume, WriteBlocks, S_OK, WaitTimeout);
        } else {
            TEST_QUICK_RESPONSE(runtime, WriteBlocks, S_OK);
        }
    }

    void DoThrottlerTestWhenTabletRestarts(bool sysTabletRestart)
    {
        constexpr auto MaxThrottlerDelay = TDuration::Seconds(2);
        TThrottledVolumeTestEnv env(
            5,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            MaxThrottlerDelay);
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        auto request = volume.CreateReadBlocksRequest(
            fiveBlocks,
            clientInfo.GetClientId());
        auto callContext = request->CallContext;
        volume.SendToPipe(std::move(request));
        TEST_NO_RESPONSE(runtime, ReadBlocks);

        if (sysTabletRestart) {
            volume.RebootSysTablet();
        } else {
            volume.RebootTablet();
        }
        TEST_QUICK_RESPONSE(runtime, ReadBlocks, E_REJECTED);

        volume.WaitReady();
        volume.AddClient(clientInfo);
        runtime->AdvanceCurrentTime(MaxThrottlerDelay);

        auto retry = volume.CreateReadBlocksRequest(
            fiveBlocks,
            clientInfo.GetClientId());
        retry->CallContext = callContext;
        volume.SendToPipe(std::move(retry));
        TEST_NO_RESPONSE(runtime, ReadBlocks);
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);
    }

    Y_UNIT_TEST(ShouldThrottleSomeOpsSSD)
    {
        DoTestShouldThrottleSomeOps(NCloud::NProto::STORAGE_MEDIA_SSD, false);
    }

    Y_UNIT_TEST(ShouldThrottleSomeOpsSSDWithDiskSpaceScore)
    {
        DoTestShouldThrottleSomeOps(NCloud::NProto::STORAGE_MEDIA_SSD, true);
    }

    Y_UNIT_TEST(ShouldThrottleSomeOpsHybrid)
    {
        DoTestShouldThrottleSomeOps(NCloud::NProto::STORAGE_MEDIA_HYBRID, false);
    }

    Y_UNIT_TEST(ShouldThrottleSomeOpsHDD)
    {
        DoTestShouldThrottleSomeOps(NCloud::NProto::STORAGE_MEDIA_HDD, false);
    }

    Y_UNIT_TEST(ShouldThrottleSomeOpsSSDNonreplicated)
    {
        DoTestShouldThrottleSomeOps(NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED, false);
    }

    void DoTestShouldNotSaveThrottlerState(const NProto::EStorageMediaKind mediaKind)
    {
        TThrottledVolumeTestEnv env(
            30'000,   // throttlerStateWriteIntervalMilliseconds
            10'000,   // boostTimeMilliseconds
            200,      // boostPercentage
            mediaKind,
            NProto::TShapingThrottlerConfig());
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);
        UNIT_ASSERT_VALUES_EQUAL(10'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 9'000

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(30'000));

        const auto thirtyThreeBlocks = TBlockRange64::WithLength(0, 33);

        volume.SendReadBlocksRequest(thirtyThreeBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 7'250

        volume.RebootTablet();
        volume.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(10'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());
    }

    Y_UNIT_TEST(ShouldNotSaveThrottlerStateOnSSD)
    {
        DoTestShouldNotSaveThrottlerState(NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldNotSaveThrottlerStateOnSSDNonreplicated)
    {
        DoTestShouldNotSaveThrottlerState(NProto::EStorageMediaKind::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    void DoTestShouldSaveThrottlerState(const NProto::EStorageMediaKind mediaKind)
    {
        TThrottledVolumeTestEnv env(
            30'000,   // throttlerStateWriteIntervalMilliseconds
            10'000,   // boostTimeMilliseconds
            200,      // boostPercentage
            mediaKind,
            NProto::TShapingThrottlerConfig());
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);
        UNIT_ASSERT_VALUES_EQUAL(10'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 9'000

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(30'000));

        const auto thirtyThreeBlocks = TBlockRange64::WithLength(0, 33);

        volume.SendReadBlocksRequest(thirtyThreeBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 7'250

        volume.RebootTablet();
        volume.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(7'250, volume.StatVolume()->Record.GetStats().GetBoostBudget());
    }

    Y_UNIT_TEST(ShouldSaveThrottlerStateOnHybrid)
    {
        DoTestShouldSaveThrottlerState(NProto::EStorageMediaKind::STORAGE_MEDIA_HYBRID);
    }

    Y_UNIT_TEST(ShouldSaveThrottlerStateOnHDD)
    {
        DoTestShouldSaveThrottlerState(NProto::EStorageMediaKind::STORAGE_MEDIA_HDD);
    }

    void DoTestShouldSaveThrottlerStateWhenShapingThrottlerEnabled(const NProto::EStorageMediaKind mediaKind)
    {
        NProto::TShapingThrottlerConfig shapingThrottlerConfig;
        NProto::TShapingThrottlerQuota shapingThrottlerQuota;
        NProto::TPerformanceProfile performanceProfile;
        performanceProfile.SetIops(1000);
        performanceProfile.SetBandwidth(100_MB);
        shapingThrottlerQuota.MutableWrite()->CopyFrom(performanceProfile);
        shapingThrottlerQuota.MutableRead()->CopyFrom(performanceProfile);
        shapingThrottlerQuota.SetExpectedIoParallelism(1);
        shapingThrottlerQuota.SetMaxBudget(100000);
        shapingThrottlerQuota.SetBudgetRefillTime(100000);
        shapingThrottlerQuota.SetBudgetSpendRate(1.0);

        shapingThrottlerConfig.MutableSsdQuota()->CopyFrom(shapingThrottlerQuota);
        shapingThrottlerConfig.MutableHddQuota()->CopyFrom(shapingThrottlerQuota);
        shapingThrottlerConfig.MutableNonreplQuota()->CopyFrom(shapingThrottlerQuota);
        shapingThrottlerConfig.MutableMirror2Quota()->CopyFrom(shapingThrottlerQuota);
        shapingThrottlerConfig.MutableMirror3Quota()->CopyFrom(shapingThrottlerQuota);

        TThrottledVolumeTestEnv env(
            30'000,   // throttlerStateWriteIntervalMilliseconds
            10'000,   // boostTimeMilliseconds
            200,      // boostPercentage
            mediaKind,
            std::move(shapingThrottlerConfig));
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);
        UNIT_ASSERT_VALUES_EQUAL(10'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 9'000

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(30'000));

        const auto thirtyThreeBlocks = TBlockRange64::WithLength(0, 33);

        volume.SendReadBlocksRequest(thirtyThreeBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 7'250

        volume.RebootTablet();
        volume.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(7'250, volume.StatVolume()->Record.GetStats().GetBoostBudget());
    }

    Y_UNIT_TEST(ShouldSaveThrottlerStateWhenShapingThrottlerEnabledOnHDD)
    {
        DoTestShouldSaveThrottlerStateWhenShapingThrottlerEnabled(NProto::EStorageMediaKind::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldSaveThrottlerStateWhenShapingThrottlerEnabledOnSSD)
    {
        DoTestShouldSaveThrottlerStateWhenShapingThrottlerEnabled(NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldSaveThrottlerStateWhenShapingThrottlerEnabledOnSSDNonreplicated)
    {
        DoTestShouldSaveThrottlerStateWhenShapingThrottlerEnabled(NProto::EStorageMediaKind::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldNotSaveThrottlerStateBeforeTimeout)
    {
        TThrottledVolumeTestEnv env(
            30'000,   // throttlerStateWriteIntervalMilliseconds
            10'000,   // boostTimeMilliseconds
            200,      // boostPercentage
            NCloud::NProto::EStorageMediaKind::STORAGE_MEDIA_HDD,
            NProto::TShapingThrottlerConfig());
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);
        UNIT_ASSERT_VALUES_EQUAL(10'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 9'000

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(30'000));

        const auto thirtyThreeBlocks = TBlockRange64::WithLength(0, 33);

        volume.SendReadBlocksRequest(thirtyThreeBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 7'250

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(25'000));

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 8'000

        volume.RebootTablet();
        volume.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(7'250, volume.StatVolume()->Record.GetStats().GetBoostBudget());
    }

    Y_UNIT_TEST(ShouldNotRefillThrottlerStateUponUpdateConfigRequest)
    {
        NProto::TStorageServiceConfig config;
        config.SetThrottlingEnabled(true);
        config.SetThrottlerStateWriteInterval(TDuration::Seconds(1).MilliSeconds());
        config.SetMaxThrottlerDelay(TDuration::Seconds(25).MilliSeconds());
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        {
            auto request = volume.CreateUpdateVolumeConfigRequest(
                DefaultBlockSize,
                1,
                100,
                DefaultBlockSize,
                true,
                1,
                NCloud::NProto::STORAGE_MEDIA_HDD
            );
            request->Record.MutableVolumeConfig()->SetPerformanceProfileBoostTime(10'000);
            request->Record.MutableVolumeConfig()->SetPerformanceProfileBoostPercentage(200);
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvUpdateVolumeConfigResponse();
            UNIT_ASSERT_C(
                response->Record.GetStatus() == NKikimrBlockStore::OK,
                "Unexpected status: " <<
                NKikimrBlockStore::EStatus_Name(response->Record.GetStatus()));
            volume.WaitReady();
        }

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);
        UNIT_ASSERT_VALUES_EQUAL(10'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);   // boost = 9'000

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(config.GetThrottlerStateWriteInterval()));

        {
            auto request = volume.CreateUpdateVolumeConfigRequest(
                DefaultBlockSize,
                1,
                100,
                DefaultBlockSize,
                true,
                1,
                NCloud::NProto::STORAGE_MEDIA_HDD
            );
            request->Record.MutableVolumeConfig()->SetPerformanceProfileBoostTime(10'000);
            request->Record.MutableVolumeConfig()->SetPerformanceProfileBoostPercentage(200);
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvUpdateVolumeConfigResponse();
            UNIT_ASSERT_C(
                response->Record.GetStatus() == NKikimrBlockStore::OK,
                "Unexpected status: " <<
                NKikimrBlockStore::EStatus_Name(response->Record.GetStatus()));
            volume.WaitReady();
        }

        volume.RebootTablet();
        volume.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(9'000, volume.StatVolume()->Record.GetStats().GetBoostBudget());
    }

    Y_UNIT_TEST(ShouldNoticePerformanceProfileChanges)
    {
        NProto::TStorageServiceConfig config;
        config.SetThrottlingEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        auto storageConfig = std::make_shared<TStorageConfig>(
            config,
            std::make_shared<NFeatures::TFeaturesConfig>());

        ui32 hasProfileModificationsCounter = 0;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->Recipient == MakeStorageStatsServiceId() &&
                    event->GetTypeRewrite() ==
                        TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg =
                        event->Get<TEvStatsService::TEvVolumeSelfCounters>();

                    hasProfileModificationsCounter =
                        msg->VolumeSelfCounters->Simple
                            .HasPerformanceProfileModifications.Value;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TVolumeClient volume(*runtime);
        NKikimrBlockStore::TVolumeConfig defaultVolumeConfig;
        {
            auto request = volume.CreateUpdateVolumeConfigRequest();
            defaultVolumeConfig = request->Record.GetVolumeConfig();
            auto volumeParams = ComputeVolumeParams(
                *storageConfig,
                defaultVolumeConfig.GetBlockSize(),
                defaultVolumeConfig.GetPartitions(0).GetBlockCount(),
                static_cast<NProto::EStorageMediaKind>(
                    defaultVolumeConfig.GetStorageMediaKind()),
                static_cast<ui32>(defaultVolumeConfig.GetPartitions().size()),
                defaultVolumeConfig.GetCloudId(),
                defaultVolumeConfig.GetFolderId(),
                defaultVolumeConfig.GetDiskId(),
                defaultVolumeConfig.GetIsSystem(),
                !defaultVolumeConfig.GetBaseDiskId().empty());
            ResizeVolume(
                *storageConfig,
                volumeParams,
                {},
                {},
                defaultVolumeConfig);
        }

        {
            auto request = volume.CreateUpdateVolumeConfigRequest();
            *request->Record.MutableVolumeConfig() = defaultVolumeConfig;
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvUpdateVolumeConfigResponse();
            UNIT_ASSERT_C(
                response->Record.GetStatus() == NKikimrBlockStore::OK,
                "Unexpected status: " << NKikimrBlockStore::EStatus_Name(
                    response->Record.GetStatus()));
        }

        volume.WaitReady();
        // Update to the same performance profile settings doesn't count as
        // change
        {
            volume.SendToPipe(
                std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(0, hasProfileModificationsCounter);
        }

        // Setting at least one parameter a custom value counts
        {
            auto request = volume.CreateUpdateVolumeConfigRequest();
            *request->Record.MutableVolumeConfig() = defaultVolumeConfig;
            request->Record.MutableVolumeConfig()->SetVersion(2);
            request->Record.MutableVolumeConfig()
                ->SetPerformanceProfileBoostTime(10'000);
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvUpdateVolumeConfigResponse();
            UNIT_ASSERT_C(
                response->Record.GetStatus() == NKikimrBlockStore::OK,
                "Unexpected status: " << NKikimrBlockStore::EStatus_Name(
                    response->Record.GetStatus()));
        }

        volume.WaitReady();

        {
            volume.SendToPipe(
                std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(1, hasProfileModificationsCounter);
        }

        volume.RebootTablet();
        volume.WaitReady();

        // Rebooting volume tablet should not decrease the counter
        {
            volume.SendToPipe(
                std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(1, hasProfileModificationsCounter);
        }

        // Reverting back to suggested performance profile decreases the counter
        {
            auto request = volume.CreateUpdateVolumeConfigRequest();
            *request->Record.MutableVolumeConfig() = defaultVolumeConfig;
            request->Record.MutableVolumeConfig()->SetVersion(3);
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvUpdateVolumeConfigResponse();
            UNIT_ASSERT_C(
                response->Record.GetStatus() == NKikimrBlockStore::OK,
                "Unexpected status: " << NKikimrBlockStore::EStatus_Name(
                    response->Record.GetStatus()));
        }

        volume.WaitReady();

        {
            volume.SendToPipe(
                std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(0, hasProfileModificationsCounter);
        }
    }

    Y_UNIT_TEST(ShouldExposeRealMaxWriteBandwidthAccordingToWriteCostMultiplier)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetThrottlingEnabled(true);
        auto runtime = PrepareTestActorRuntime(storageServiceConfig);

        bool receivedSelfCounters = false;
        ui64 lastRealMaxWriteBandwidth = 0;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->Recipient == MakeStorageStatsServiceId() &&
                    event->GetTypeRewrite() ==
                        TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg =
                        event->Get<TEvStatsService::TEvVolumeSelfCounters>();
                    lastRealMaxWriteBandwidth =
                        msg->VolumeSelfCounters->Simple.RealMaxWriteBandwidth
                            .Value;
                    receivedSelfCounters = true;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TVolumeClient volume(*runtime);

        constexpr ui64 maxWriteBandwidth = 1'000'003;
        volume.UpdateVolumeConfig(
            maxWriteBandwidth,
            100,
            10,
            DefaultBlockSize * 5,
            true,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
        volume.WaitReady();

        auto flushStats = [&]() -> ui64
        {
            receivedSelfCounters = false;
            volume.SendToPipe(
                std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_C(
                receivedSelfCounters,
                "Expected TEvVolumeSelfCounters after TEvUpdateCounters");
            return lastRealMaxWriteBandwidth;
        };

        // Default write cost multiplier is 1 => RealMax equals configured max.
        UNIT_ASSERT_VALUES_EQUAL(maxWriteBandwidth, flushStats());

        // Backpressure raises WriteCostMultiplier; counter is MaxWriteBw / m
        // (truncated toward zero).
        volume.SendToPipe(volume.CreateBackpressureReport({4, 0, 0, 0}));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui64>(static_cast<double>(maxWriteBandwidth) / 4),
            flushStats());

        // Clearing backpressure restores multiplier 1.
        volume.SendToPipe(volume.CreateBackpressureReport({0, 0, 0, 0}));
        UNIT_ASSERT_VALUES_EQUAL(maxWriteBandwidth, flushStats());

        // Multiplier is capped by MaxWriteCostMultiplier (default 10).
        volume.SendToPipe(volume.CreateBackpressureReport({100, 0, 0, 0}));
        UNIT_ASSERT_VALUES_EQUAL(maxWriteBandwidth / 10, flushStats());
    }

    Y_UNIT_TEST(ShouldMaintainRequestOrderWhenThrottling)
    {
        TThrottledVolumeTestEnv env(6);
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        const auto oneBlock = TBlockRange64::MakeOneBlock(0);
        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_NO_RESPONSE(runtime, ReadBlocks);

        // small request shouldn't be able to bypass the large one that was sent earlier
        volume.SendReadBlocksRequest(oneBlock, clientInfo.GetClientId());
        TEST_NO_RESPONSE(runtime, ReadBlocks);

        TICK(runtime);
        TEST_NO_RESPONSE(runtime, ReadBlocks);
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);
    }

    Y_UNIT_TEST(ShouldProperlyProcessOldPostponedRequestsAfterConfigUpdate)
    {
        TThrottledVolumeTestEnv env(5);
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        const auto fiveBlocks = TBlockRange64::WithLength(0, 5);

        volume.SendReadBlocksRequest(fiveBlocks, clientInfo.GetClientId());
        TEST_NO_RESPONSE(runtime, ReadBlocks);

        volume.UpdateVolumeConfig(0, 0, 0, 0, false, 2);

        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);
    }

    Y_UNIT_TEST(ShouldRespondToThrottledRequestsUponTabletDeath)
    {
        DoThrottlerTestWhenTabletRestarts(false);
    }

    Y_UNIT_TEST(ShouldRespondToThrottledRequestsUponSysTabletDeath)
    {
        DoThrottlerTestWhenTabletRestarts(true);
    }

    Y_UNIT_TEST(ShouldntThrottleIfThrottlingIsDisabledInMountOptions)
    {
        const auto theRange = TBlockRange64::MakeClosedInterval(0, 10);

        auto throttledClient = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        ui32 mountFlags = 0;
        SetProtoFlag(mountFlags, NProto::MF_THROTTLING_DISABLED);

        auto specialClient = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_REMOTE,
            mountFlags);

        {
            TThrottledVolumeTestEnv env(theRange.Size());
            auto& runtime = env.Runtime;
            //auto& volume = *env.Volume;
            TVolumeClient throttledVolumeClient(*runtime);
            TVolumeClient specialVolumeClient(*runtime);

            throttledVolumeClient.AddClient(throttledClient);
            specialVolumeClient.AddClient(specialClient);

            {
                auto request = throttledVolumeClient.CreateReadBlocksRequest(
                    theRange,
                    throttledClient.GetClientId()
                );

                throttledVolumeClient.SendToPipe(std::move(request));
                TEST_NO_RESPONSE(runtime, ReadBlocks);
            }

            {
                auto request = specialVolumeClient.CreateReadBlocksRequest(
                    theRange,
                    specialClient.GetClientId()
                );

                specialVolumeClient.SendToPipe(std::move(request));

                TEST_QUICK_RESPONSE(runtime, ReadBlocks, S_OK);
            }
        }

        {
            TThrottledVolumeTestEnv env(theRange.Size());
            auto& runtime = env.Runtime;
            //auto& volume = *env.Volume;
            TVolumeClient throttledVolumeClient(*runtime);
            TVolumeClient specialVolumeClient(*runtime);

            throttledVolumeClient.AddClient(throttledClient);
            specialVolumeClient.AddClient(specialClient);

            {
                auto request = specialVolumeClient.CreateReadBlocksRequest(
                    theRange,
                    specialClient.GetClientId()
                );

                specialVolumeClient.SendToPipe(std::move(request));
                TEST_QUICK_RESPONSE(runtime, ReadBlocks, S_OK);
            }

            {
                auto request = throttledVolumeClient.CreateReadBlocksRequest(
                    theRange,
                    throttledClient.GetClientId()
                );

                throttledVolumeClient.SendToPipe(std::move(request));
                TEST_NO_RESPONSE(runtime, ReadBlocks);
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectRequestsThrottledForTooLong)
    {
        TThrottledVolumeTestEnv env(
            5,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            TDuration::Seconds(1));
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        // The first read consumes the entire delay budget of the next read.
        const auto threeBlocks = TBlockRange64::WithLength(0, 3);
        volume.SendReadBlocksRequest(threeBlocks, clientInfo.GetClientId());
        TEST_NO_RESPONSE(runtime, ReadBlocks);

        constexpr ui64 QueuedReadCookie = 1;
        const auto oneBlock = TBlockRange64::MakeOneBlock(0);
        auto queuedRead =
            volume.CreateReadBlocksRequest(oneBlock, clientInfo.GetClientId());
        auto queuedReadCallContext = queuedRead->CallContext;
        volume.SendToPipe(std::move(queuedRead), QueuedReadCookie);
        TEST_NO_RESPONSE(runtime, ReadBlocks);

        auto rejected =
            runtime->GrabEdgeEventIf<TEvService::TEvReadBlocksResponse>(
                volume.GetSender(),
                [](const auto& ev) { return ev->Cookie == QueuedReadCookie; },
                TDuration::Seconds(1));
        UNIT_ASSERT(rejected);
        UNIT_ASSERT_VALUES_EQUAL(E_BS_THROTTLED, rejected->Get()->GetStatus());
        UNIT_ASSERT_VALUES_UNEQUAL(
            0,
            rejected->Get()->Record.GetHeaders().GetThrottler().GetDelay());
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);

        // The wait of the rejected attempt should not count towards the delay
        // limit of its retry.
        auto retry =
            volume.CreateReadBlocksRequest(oneBlock, clientInfo.GetClientId());
        retry->CallContext = queuedReadCallContext;
        volume.SendToPipe(std::move(retry));
        TEST_NO_RESPONSE(runtime, ReadBlocks);
        TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);

        volume.SendReadBlocksRequest(
            TBlockRange64::WithLength(0, 10),
            clientInfo.GetClientId());
        auto immediate = volume.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_BS_THROTTLED, immediate->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            immediate->Record.GetHeaders().GetThrottler().GetDelay());
    }

    Y_UNIT_TEST(ShouldReportIngestTimeOfEachRequestSharingCallContext)
    {
        TThrottledVolumeTestEnv env(5);
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        ui64 ingestedReads = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvStatsService::EvVolumeSelfCounters &&
                    event->Recipient == MakeStorageStatsServiceId())
                {
                    const auto* msg =
                        event->Get<TEvStatsService::TEvVolumeSelfCounters>();
                    for (const auto& [_, count]:
                         msg->VolumeSelfCounters->IngestTimeRequestCounters
                             .ReadBlocks.GetBuckets())
                    {
                        ingestedReads += count;
                    }
                }
                return false;
            });

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        // The device handler splits a large request into consecutive
        // subrequests with the same call context.
        auto callContext = MakeIntrusive<TCallContext>();
        constexpr ui64 SubrequestCount = 2;
        for (ui64 i = 0; i < SubrequestCount; ++i) {
            auto request = volume.CreateReadBlocksRequest(
                TBlockRange64::WithLength(0, 3),
                clientInfo.GetClientId());
            request->CallContext = callContext;
            volume.SendToPipe(std::move(request));
            TEST_NO_RESPONSE(runtime, ReadBlocks);
            TEST_RESPONSE(volume, ReadBlocks, S_OK, WaitTimeout);
        }

        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL(SubrequestCount, ingestedReads);
    }

    Y_UNIT_TEST(ShouldAcceptAddClientRequestWithLargerRequestGeneration)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        auto addClientRequest = volume.CreateAddClientRequest(clientInfo);
        SetRequestGeneration(1, *addClientRequest);
        volume.SendToPipe(std::move(addClientRequest));
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        addClientRequest = volume.CreateAddClientRequest(clientInfo);
        SetRequestGeneration(2, *addClientRequest);
        volume.SendToPipe(std::move(addClientRequest));
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlocksRequest)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        const auto range = TBlockRange64::WithLength(0, 1);
        {
            auto request = volume.CreateDescribeBlocksRequest(
                range,
                clientInfo.GetClientId()
            );

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlocksRequestForMultipartitionVolume)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,  // maxBandwidth
            0,  // maxIops
            0,  // burstPercentage
            0,  // maxPostponedWeight
            false,  // throttlingEnabled
            1,  // version
            NCloud::NProto::EStorageMediaKind::STORAGE_MEDIA_HDD,
            8192,  // block count per partition
            "vol0",  // diskId
            "cloud",  // cloudId
            "folder",  // folderId
            2, // partitions count
            2  // blocksPerStripe
        );
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        auto range = TBlockRange64::WithLength(1, 8192);
        volume.WriteBlocks(range, clientInfo.GetClientId(), 'X');

        auto request = volume.CreateDescribeBlocksRequest(
            range,
            clientInfo.GetClientId()
        );

        volume.SendToPipe(std::move(request));
        const auto response1 = volume.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
        auto& message1 = response1->Record;

        UNIT_ASSERT(SUCCEEDED(response1->GetStatus()));
        UNIT_ASSERT_VALUES_EQUAL(0, message1.FreshBlockRangesSize());
        UNIT_ASSERT_VALUES_EQUAL(8, message1.BlobPiecesSize());
        for (const auto& piece: message1.GetBlobPieces()) {
            UNIT_ASSERT(piece.HasNotCompressedMarker());
        }

        // Sort blob pieces because partitions may answer in any order.
        SortBy(
            *message1.MutableBlobPieces(),
            [](const auto& blobPiece) {
                return blobPiece.GetRanges(0).GetBlockIndex();
            }
        );

        const auto& blobPiece1 = message1.GetBlobPieces(0);
        UNIT_ASSERT_VALUES_EQUAL(513, blobPiece1.RangesSize());
        const auto& range1 = blobPiece1.GetRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(0, range1.GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(1, range1.GetBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(1, range1.GetBlocksCount());

        const auto& range2 = blobPiece1.GetRanges(1);
        UNIT_ASSERT_VALUES_EQUAL(1, range2.GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(4, range2.GetBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(2, range2.GetBlocksCount());

        range = TBlockRange64::WithLength(9000, 256);
        volume.WriteBlocks(range, clientInfo.GetClientId(), 'Y');

        request = volume.CreateDescribeBlocksRequest(
            range,
            clientInfo.GetClientId()
        );

        volume.SendToPipe(std::move(request));
        const auto response2 = volume.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
        auto& message2 = response2->Record;

        UNIT_ASSERT(SUCCEEDED(response2->GetStatus()));
        UNIT_ASSERT_VALUES_EQUAL(256, message2.FreshBlockRangesSize());
        UNIT_ASSERT_VALUES_EQUAL(0, message2.BlobPiecesSize());

        // Sort fresh block ranges because partitions may answer in any order.
        SortBy(
            *message2.MutableFreshBlockRanges(),
            [](const auto& freshBlockRange) {
                return freshBlockRange.GetStartIndex();
            }
        );

        const auto& freshBlockRange1 = message2.GetFreshBlockRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(9000, freshBlockRange1.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(1, freshBlockRange1.GetBlocksCount());

        TString actualContent;
        for (size_t i = 0; i < message2.FreshBlockRangesSize(); ++i) {
            const auto& freshRange = message2.GetFreshBlockRanges(i);
            actualContent += freshRange.GetBlocksContent();
        }

        UNIT_ASSERT_VALUES_EQUAL(range.Size() * DefaultBlockSize, actualContent.size());
        for (size_t i = 0; i < actualContent.size(); i++) {
            UNIT_ASSERT_VALUES_EQUAL('Y', actualContent[i]);
        }

        range = TBlockRange64::WithLength(10000, 1);
        volume.WriteBlocks(range, clientInfo.GetClientId(), 'Z');

        request = volume.CreateDescribeBlocksRequest(
            range,
            clientInfo.GetClientId()
        );

        volume.SendToPipe(std::move(request));
        const auto response3 = volume.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
        const auto& message3 = response3->Record;

        UNIT_ASSERT(SUCCEEDED(response3->GetStatus()));
        UNIT_ASSERT_VALUES_EQUAL(1, message3.FreshBlockRangesSize());
        UNIT_ASSERT_VALUES_EQUAL(0, message3.BlobPiecesSize());

        const auto& freshBlockRange2 = message3.GetFreshBlockRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(10000, freshBlockRange2.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(1, freshBlockRange2.GetBlocksCount());
    }

    Y_UNIT_TEST(ShouldHandleGetUsedBlocksRequest)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.SendToPipe(
            std::make_unique<TEvVolume::TEvGetUsedBlocksRequest>()
        );
        auto response = volume.RecvResponse<TEvVolume::TEvGetUsedBlocksResponse>();
        UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
    }

    Y_UNIT_TEST(ShouldProperlySetDisconnectTimeAtStartup)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto unmountTime = TDuration::Seconds(10);
        storageServiceConfig.SetClientRemountPeriod(TDuration::Seconds(10).MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(TDuration::Seconds(10).MilliSeconds());

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo1);

        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }

        volume.RebootTablet();

        runtime->AdvanceCurrentTime(unmountTime / 2);
        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }

        volume.RebootTablet();
        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }
        runtime->AdvanceCurrentTime(unmountTime / 2);

        volume.AddClient(clientInfo2);
    }

    Y_UNIT_TEST(ShouldClearPersistedDisconnectTimeUponReconnect)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto unmountTime = TDuration::Seconds(10);
        storageServiceConfig.SetClientRemountPeriod(unmountTime.MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(unmountTime.MilliSeconds());
        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo1);

        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }

        volume.RebootTablet();

        runtime->AdvanceCurrentTime(unmountTime / 2);
        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }
        volume.AddClient(clientInfo1);

        volume.RebootTablet();
        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }
        runtime->AdvanceCurrentTime(unmountTime / 2);

        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }
    }

    Y_UNIT_TEST(ShouldRejectAddClientIfMountSeqNumberIsNotGreaterThanCurrent)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto unmountTime = TDuration::Seconds(10);
        storageServiceConfig.SetClientRemountPeriod(unmountTime.MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(unmountTime.MilliSeconds());

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            0);

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            0);

        volume.AddClient(clientInfo1);

        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }

        clientInfo1.SetMountSeqNumber(1);
        volume.AddClient(clientInfo1);

        clientInfo2.SetMountSeqNumber(1);
        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT(response->GetStatus() == E_BS_MOUNT_CONFLICT);
        }
    }

    Y_UNIT_TEST(ShouldResetMountSeqNumberWhenClientIsRemoved)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto unmountTime = TDuration::Seconds(10);
        storageServiceConfig.SetClientRemountPeriod(unmountTime.MilliSeconds());
        storageServiceConfig.SetInactiveClientsTimeout(unmountTime.MilliSeconds());

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            1);

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            0);

        volume.AddClient(clientInfo1);

        volume.SendAddClientRequest(clientInfo2);
        {
            auto response = volume.RecvAddClientResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_BS_MOUNT_CONFLICT, response->GetStatus());
        }
        volume.RebootTablet();
        runtime->AdvanceCurrentTime(unmountTime);
        volume.AddClient(clientInfo2);
    }

    Y_UNIT_TEST(ShouldWriteToCorrectDeviceRanges)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2 * DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize
        );

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(2, devices.size());

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        auto range = TBlockRange64::MakeClosedInterval(
            devices[0].GetBlockCount() - 1,
            devices[0].GetBlockCount() + 98);

        volume.WriteBlocks(range, clientInfo.GetClientId(), 'X');
        auto resp = volume.ReadBlocks(range, clientInfo.GetClientId());
        const auto& bufs = resp->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(100, bufs.size());
        for (const auto& buf: bufs) {
            for (auto c: buf) {
                UNIT_ASSERT_VALUES_EQUAL(c, 'X');
            }
        }

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldForwardRequestsToMultipartitionVolume)
    {
        NProto::TStorageServiceConfig config;
        config.SetMinChannelCount(4);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(v.GetBlocksCount(), 21 * 1024);
            UNIT_ASSERT_VALUES_EQUAL(v.GetPartitionsCount(), 3);
        }

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& volumeProto = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(
                3 * 7 * 1024,
                volumeProto.GetBlocksCount()
            );
        }

        for (ui32 i = 0; i < 21; ++i) {
            volume.WriteBlocks(
                TBlockRange64::WithLength(1024 * i, 1024),
                clientInfo.GetClientId(),
                1 + i
            );
        }

        for (ui32 i = 0; i < 21; ++i) {
            auto resp = volume.ReadBlocks(
                TBlockRange64::WithLength(1024 * i, 1024),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1024, bufs.size());
            for (ui32 j = 0; j < 1024; ++j) {
                UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1 + i), bufs[j]);
            }
        }

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(500, 501),
            clientInfo.GetClientId(),
            30
        );
        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(502, 503),
            clientInfo.GetClientId(),
            40
        );
        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(504),
            clientInfo.GetClientId(),
            50
        );

        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(500, 501),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(2, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), bufs[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), bufs[1]);
        }

        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(500, 504),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(5, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), bufs[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), bufs[1]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(40), bufs[2]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(40), bufs[3]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(50), bufs[4]);
        }

        volume.ZeroBlocks(
            TBlockRange64::MakeClosedInterval(503, 1526),
            clientInfo.GetClientId()
        );
        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(500, 504),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(5, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), bufs[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), bufs[1]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(40), bufs[2]);
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[3]);
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[4]);
        }

        volume.ZeroBlocks(
            TBlockRange64::MakeOneBlock(500),
            clientInfo.GetClientId()
        );
        volume.ZeroBlocks(
            TBlockRange64::MakeOneBlock(501),
            clientInfo.GetClientId()
        );
        volume.ZeroBlocks(
            TBlockRange64::MakeOneBlock(502),
            clientInfo.GetClientId()
        );
        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(500, 504),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(5, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[0]);
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[1]);
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[2]);
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[3]);
            UNIT_ASSERT_VALUES_EQUAL(TString(), bufs[4]);
        }

        // testing single-partition requests
        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(500, 501),
            clientInfo.GetClientId(),
            50
        );
        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(502, 503),
            clientInfo.GetClientId(),
            60
        );

        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(500, 501),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(2, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(50), bufs[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(50), bufs[1]);
        }

        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(502, 503),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(2, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(60), bufs[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(60), bufs[1]);
        }
    }

    void DoTestShouldForwardLocalRequestsToMultipartitionVolume(TString tags)
    {
        NProto::TStorageServiceConfig config;
        config.SetMinChannelCount(4);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2,
            std::move(tags)
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(v.GetBlocksCount(), 21 * 1024);
            UNIT_ASSERT_VALUES_EQUAL(v.GetPartitionsCount(), 3);
        }

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        for (ui32 i = 0; i < 21; ++i) {
            volume.WriteBlocksLocal(
                TBlockRange64::WithLength(1024 * i, 1024),
                clientInfo.GetClientId(),
                GetBlockContent(1 + i)
            );
        }

        for (ui32 i = 0; i < 21; ++i) {
            auto range = TBlockRange64::WithLength(1024 * i, 1024);
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = volume.ReadBlocksLocal(
                range,
                TGuardedSgList(std::move(sglist)),
                clientInfo.GetClientId()
            );
            for (ui32 j = 0; j < 1024; ++j) {
                UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1 + i), blocks[j]);
            }
        }

        volume.WriteBlocksLocal(
            TBlockRange64::MakeClosedInterval(500, 501),
            clientInfo.GetClientId(),
            GetBlockContent(30)
        );
        volume.WriteBlocksLocal(
            TBlockRange64::MakeClosedInterval(502, 503),
            clientInfo.GetClientId(),
            GetBlockContent(40)
        );
        volume.WriteBlocksLocal(
            TBlockRange64::MakeOneBlock(504),
            clientInfo.GetClientId(),
            GetBlockContent(50)
        );

        {
            const auto range = TBlockRange64::MakeClosedInterval(500, 501);
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = volume.ReadBlocksLocal(
                range,
                TGuardedSgList(std::move(sglist)),
                clientInfo.GetClientId()
            );
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), blocks[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), blocks[1]);
        }

        {
            const auto range = TBlockRange64::MakeClosedInterval(499, 504);
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = volume.ReadBlocksLocal(
                range,
                TGuardedSgList(std::move(sglist)),
                clientInfo.GetClientId()
            );
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), blocks[0]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), blocks[1]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(30), blocks[2]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(40), blocks[3]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(40), blocks[4]);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(50), blocks[5]);
        }
    }

    Y_UNIT_TEST(ShouldForwardLocalRequestsToMultipartitionVolume)
    {
        DoTestShouldForwardLocalRequestsToMultipartitionVolume("");
    }

    Y_UNIT_TEST(ShouldForwardLocalRequestsToMultipartitionVolumeWithTrackUsed)
    {
        DoTestShouldForwardLocalRequestsToMultipartitionVolume("track-used");
    }

    Y_UNIT_TEST(ShouldForwardProtoWritesWithBigBuffersToMultipartitionVolume)
    {
        NProto::TStorageServiceConfig config;
        config.SetMinChannelCount(4);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        auto write = [&] (ui32 startIndex, ui32 blocks, char fill) {
            auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
            request->Record.SetStartIndex(startIndex);
            request->Record.MutableHeaders()->SetClientId(
                clientInfo.GetClientId());

            auto& buffers = *request->Record.MutableBlocks()->MutableBuffers();
            *buffers.Add() = TString(DefaultBlockSize * blocks, fill);

            volume.SendToPipe(std::move(request));

            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        };

        write(0, 20, 1);
        write(15, 10, 2);

        {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeClosedInterval(0, 24),
                clientInfo.GetClientId()
            );
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(25, bufs.size());
            for (ui32 i = 0; i < 15; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[i]);
            }
            for (ui32 i = 15; i < 25; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(2), bufs[i]);
            }
        }
    }

    Y_UNIT_TEST(ShouldProperlyHandleDestroyedSglistInMultipartitionVolume)
    {
        NProto::TStorageServiceConfig config;
        config.SetMinChannelCount(4);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();

        auto range = TBlockRange64::WithLength(0, 1024);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        {
            auto blockContent = GetBlockContent(1);

            TSgList sglist;
            sglist.resize(range.Size(), {blockContent.data(), blockContent.size()});
            TGuardedSgList glist(std::move(sglist));

            auto request = std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
            request->Record.SetStartIndex(range.Start);
            request->Record.MutableHeaders()->SetClientId(clientInfo.GetClientId());
            request->Record.SetBlockSize(DefaultBlockSize);
            request->Record.Sglist = glist;
            request->Record.BlocksCount = range.Size();

            glist.Close();

            volume.SendToPipe(std::move(request));

            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason()
            );
        }

        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize)
            );
            TGuardedSgList glist(std::move(sglist));
            glist.Close();

            volume.SendReadBlocksLocalRequest(
                range,
                glist,
                clientInfo.GetClientId()
            );

            auto response = volume.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason()
            );
        }
    }

    Y_UNIT_TEST(ShouldReallocateDisk)
    {
        auto runtime = PrepareTestActorRuntime();

        const auto expectedBlockCount = DefaultDeviceBlockSize * DefaultDeviceBlockCount
            / DefaultBlockSize;
        const auto expectedDeviceCount = 3;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            expectedBlockCount);

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount());

        }

        {
            auto sender = runtime->AllocateEdgeActor();

            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskRequest>();
            request->Record.SetDiskId("vol0");
            request->Record.SetBlockSize(DefaultBlockSize);
            request->Record.SetBlocksCount(expectedDeviceCount * expectedBlockCount);

            runtime->Send(new IEventHandle(
                MakeDiskRegistryProxyServiceId(),
                sender,
                request.release()));
        }

        volume.ReallocateDisk();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("transport1", devices[1].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("transport2", devices[2].GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
        }
    }

    Y_UNIT_TEST(ShouldDoLiteReallocations)
    {
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(
            NProto::TStorageServiceConfig(), state);

        const auto expectedBlockCount =
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize;
        const auto expectedDeviceCount = 3;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            expectedBlockCount);

        NProto::TStorageServiceConfig patch;
        patch.SetAllowLiteDiskReallocations(true);
        volume.ChangeStorageConfig(std::move(patch));
        volume.WaitReady();

        {
            // Meta history should contain a single item.
            auto metaHistory = volume.ReadMetaHistory();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, metaHistory->Error.GetCode());
            UNIT_ASSERT_VALUES_EQUAL(1, metaHistory->MetaHistory.size());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                metaHistory->MetaHistory[0].Meta.GetIOModeTs());
        }

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount());
        }

        {
            auto sender = runtime->AllocateEdgeActor();

            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskRequest>();
            request->Record.SetDiskId("vol0");
            request->Record.SetBlockSize(DefaultBlockSize);
            request->Record.SetBlocksCount(expectedDeviceCount * expectedBlockCount);

            runtime->Send(new IEventHandle(
                MakeDiskRegistryProxyServiceId(),
                sender,
                request.release()));
        }

        volume.ReallocateDisk();

        ui32 oldNodeId = 0;
        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            oldNodeId = devices[0].GetNodeId();
        }

        {
            // No lite reallocation, since device count was changed. Meta
            // history contains 2 items now.
            auto metaHistory = volume.ReadMetaHistory();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, metaHistory->Error.GetCode());
            UNIT_ASSERT_VALUES_EQUAL(2, metaHistory->MetaHistory.size());
        }

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvDiskRegistry::EvAllocateDiskResponse: {
                        auto* msg = event->Get<
                            TEvDiskRegistry::TEvAllocateDiskResponse>();
                        for (auto& device: *msg->Record.MutableDevices()) {
                            device.SetNodeId(device.GetNodeId() + 1);
                        }
                        break;
                    }
                }
                return false;
            });

        volume.ReallocateDisk();
        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL(oldNodeId + 1, devices[0].GetNodeId());
        }

        {
            // Lite reallocation happened. Meta history still contains 2 items.
            auto metaHistory = volume.ReadMetaHistory();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, metaHistory->Error.GetCode());
            UNIT_ASSERT_VALUES_EQUAL(2, metaHistory->MetaHistory.size());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                metaHistory->MetaHistory[1].Meta.GetIOModeTs());
        }

        runtime->SetEventFilter([](TTestActorRuntimeBase&,
                                   TAutoPtr<IEventHandle>&) { return false; });
        auto now = Now();
        state->Disks["vol0"].IOModeTs = now;
        state->Disks["vol0"].Devices[0].SetStateMessage("test_message");
        state->Disks["vol0"].Devices[0].SetStateTs(now.MicroSeconds());
        state->Disks["vol0"].Devices[0].SetState(NProto::DEVICE_STATE_WARNING);
        volume.ReallocateDisk();
        {
            // Lite reallocation happened. Meta history still contains 2 items.
            auto metaHistory = volume.ReadMetaHistory();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, metaHistory->Error.GetCode());
        }

        state->Disks["vol0"].MuteIOErrors = true;
        volume.ReallocateDisk();
        {
            // No lite reallocation, since MuteIOErrors has changed. Meta
            // history contains 3 items now.
            auto metaHistory = volume.ReadMetaHistory();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, metaHistory->Error.GetCode());
            UNIT_ASSERT_VALUES_EQUAL(3, metaHistory->MetaHistory.size());
            UNIT_ASSERT_VALUES_EQUAL(
                now.MicroSeconds(),
                metaHistory->MetaHistory.back().Meta.GetIOModeTs());
            UNIT_ASSERT_VALUES_EQUAL(
                "test_message",
                metaHistory->MetaHistory.back()
                    .Meta.GetDevices()[0]
                    .GetStateMessage());
            UNIT_ASSERT_VALUES_EQUAL(
                now.MicroSeconds(),
                metaHistory->MetaHistory.back()
                    .Meta.GetDevices()[0]
                    .GetStateTs());
            UNIT_ASSERT_EQUAL(
                NProto::DEVICE_STATE_WARNING,
                metaHistory->MetaHistory.back()
                    .Meta.GetDevices()[0]
                    .GetState());
        }
    }

    Y_UNIT_TEST(ShouldRejectAllocateDiskResponseWithInvalidDeviceSizes)
    {
        auto runtime = PrepareTestActorRuntime();

        const auto expectedBlockCount = DefaultDeviceBlockSize * DefaultDeviceBlockCount
            / DefaultBlockSize;
        const auto expectedDeviceCount = 3;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            expectedDeviceCount * expectedBlockCount);

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", devices[0].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid1", devices[1].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid2", devices[2].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
        }

        {
            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskResponse>();
            auto* device0 = request->Record.AddDevices();
            device0->SetDeviceUUID("uuid0");
            device0->SetBlocksCount(expectedBlockCount);
            device0->SetBlockSize(DefaultBlockSize);
            auto* device1 = request->Record.AddDevices();
            device1->SetDeviceUUID("uuid1_bad");
            device1->SetBlocksCount(expectedBlockCount + 1);
            device1->SetBlockSize(DefaultBlockSize);
            auto* device2 = request->Record.AddDevices();
            device2->SetDeviceUUID("uuid2");
            device2->SetBlocksCount(expectedBlockCount);
            device2->SetBlockSize(DefaultBlockSize);

            volume.SendToPipe(std::move(request));
        }

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", devices[0].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid1", devices[1].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid2", devices[2].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
        }

        {
            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskResponse>();
            auto* device0 = request->Record.AddDevices();
            device0->SetDeviceUUID("uuid0");
            device0->SetBlocksCount(expectedBlockCount);
            device0->SetBlockSize(DefaultBlockSize);
            auto* device1 = request->Record.AddDevices();
            device1->SetDeviceUUID("uuid1_bad");
            device1->SetBlocksCount(expectedBlockCount);
            device1->SetBlockSize(2 * DefaultBlockSize);
            auto* device2 = request->Record.AddDevices();
            device2->SetDeviceUUID("uuid2");
            device2->SetBlocksCount(expectedBlockCount);
            device2->SetBlockSize(DefaultBlockSize);

            volume.SendToPipe(std::move(request));
        }

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", devices[0].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid1", devices[1].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid2", devices[2].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
        }

        {
            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskResponse>();
            auto* device0 = request->Record.AddDevices();
            device0->SetDeviceUUID("uuid0");
            device0->SetBlocksCount(expectedBlockCount);
            device0->SetBlockSize(DefaultBlockSize);
            auto* device1 = request->Record.AddDevices();
            device1->SetDeviceUUID("uuid1_good");
            device1->SetBlocksCount(expectedBlockCount);
            device1->SetBlockSize(DefaultBlockSize);
            auto* device2 = request->Record.AddDevices();
            device2->SetDeviceUUID("uuid2");
            device2->SetBlocksCount(expectedBlockCount);
            device2->SetBlockSize(DefaultBlockSize);

            volume.SendToPipe(std::move(request));
        }

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", devices[0].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid1_good", devices[1].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid2", devices[2].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
        }

        {
            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskResponse>();
            auto* device0 = request->Record.AddDevices();
            device0->SetDeviceUUID("uuid0");
            device0->SetBlocksCount(expectedBlockCount);
            device0->SetBlockSize(DefaultBlockSize);
            auto* device1 = request->Record.AddDevices();
            device1->SetDeviceUUID("uuid1_bad");
            device1->SetBlocksCount(expectedBlockCount + 1);
            device1->SetBlockSize(DefaultBlockSize);
            auto* device2 = request->Record.AddDevices();
            device2->SetDeviceUUID("uuid2");
            device2->SetBlocksCount(expectedBlockCount);
            device2->SetBlockSize(DefaultBlockSize);
            auto* device3 = request->Record.AddDevices();
            device3->SetDeviceUUID("uuid3");
            device3->SetBlocksCount(expectedBlockCount);
            device3->SetBlockSize(DefaultBlockSize);

            volume.SendToPipe(std::move(request));
        }

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", devices[0].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid1_good", devices[1].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid2", devices[2].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
        }

        {
            auto request = std::make_unique<TEvDiskRegistry::TEvAllocateDiskResponse>();
            auto* device0 = request->Record.AddDevices();
            device0->SetDeviceUUID("uuid0");
            device0->SetBlocksCount(expectedBlockCount);
            device0->SetBlockSize(DefaultBlockSize);
            auto* device1 = request->Record.AddDevices();
            device1->SetDeviceUUID("uuid1_better");
            device1->SetBlocksCount(expectedBlockCount);
            device1->SetBlockSize(DefaultBlockSize);
            auto* device2 = request->Record.AddDevices();
            device2->SetDeviceUUID("uuid2");
            device2->SetBlocksCount(expectedBlockCount);
            device2->SetBlockSize(DefaultBlockSize);
            auto* device3 = request->Record.AddDevices();
            device3->SetDeviceUUID("uuid3");
            device3->SetBlocksCount(expectedBlockCount);
            device3->SetBlockSize(DefaultBlockSize);

            volume.SendToPipe(std::move(request));
        }

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            UNIT_ASSERT_VALUES_EQUAL(expectedDeviceCount + 1, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("uuid0", devices[0].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[0].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid1_better", devices[1].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[1].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid2", devices[2].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[2].GetBlockCount()
            );
            UNIT_ASSERT_VALUES_EQUAL("uuid3", devices[3].GetDeviceUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedBlockCount,
                devices[3].GetBlockCount()
            );
        }
    }

    Y_UNIT_TEST(ShouldSupportReadOnlyMode)
    {
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(
            NProto::TStorageServiceConfig(), state);

        const auto expectedBlockCount = DefaultDeviceBlockSize * DefaultDeviceBlockCount
            / DefaultBlockSize;

        TVolumeClient volume(*runtime);

        auto updateConfig = [&, version = 1] () mutable {
            volume.UpdateVolumeConfig(
                0,
                0,
                0,
                0,
                false,
                version++,
                NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                expectedBlockCount);
        };

        updateConfig();

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& volume = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, volume.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                volume.GetDevices(0).GetTransportId());
        }

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);
        volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());

        auto& disk = state->Disks.at("vol0");
        disk.IOMode = NProto::VOLUME_IO_ERROR_READ_ONLY;
        volume.ReallocateDisk();

        // reallocate disk will trigger pipes reset, so reestablish connection
        volume.ReconnectPipe();

        updateConfig();
        volume.AddClient(clientInfo);

        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1);
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_IO, response->GetStatus());

            volume.ReadBlocks(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId());
        }

        disk.IOMode = NProto::VOLUME_IO_OK;
        volume.ReallocateDisk();
        // reallocate disk will trigger pipes reset, so reestablish connection
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);
        volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldSupportCompactRangesForMultipartitionVolume)
    {
        NProto::TStorageServiceConfig config;
        config.SetMinChannelCount(4);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(v.GetBlocksCount(), 21 * 1024);
            UNIT_ASSERT_VALUES_EQUAL(v.GetPartitionsCount(), 3);
        }

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        for (ui32 i = 0; i < 21; ++i) {
            volume.WriteBlocks(
                TBlockRange64::WithLength(1024 * i, 1024),
                clientInfo.GetClientId(),
                1 + i
            );
        }

        auto compactResponse = volume.CompactRange(
            TBlockRange64::MakeClosedInterval(0, 21 * 1024),
            "op1");
        UNIT_ASSERT_VALUES_UNEQUAL(true, compactResponse->Record.GetOperationId().empty());

        auto response = volume.GetCompactionStatus("op1");
        UNIT_ASSERT_VALUES_UNEQUAL(0, response->Record.GetTotal());
    }


    Y_UNIT_TEST(ShouldMuteIOErrorsViaTag)
    {
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = TTestRuntimeBuilder()
            .With(state)
            .Build();

        TVolumeClient volume(*runtime);

        auto updateVolumeConfig = volume.TagUpdater(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize);

        updateVolumeConfig("");

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);
        volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());

        auto& disk = state->Disks.at("vol0");
        disk.IOMode = NProto::VOLUME_IO_ERROR_READ_ONLY;
        volume.ReallocateDisk();

        // reallocate disk will trigger pipes reset, so reestablish connection
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);
        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1);
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_IO, response->GetStatus());
        }

        updateVolumeConfig("mute-io-errors");
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        volume.ReallocateDisk();

        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1);
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_IO_SILENT, response->GetStatus());
            UNIT_ASSERT(HasProtoFlag(
                response->GetError().GetFlags(),
                NProto::EF_SILENT));
        }
    }

    Y_UNIT_TEST(ShouldAutoMuteIOErrors)
    {
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = TTestRuntimeBuilder()
            .With(state)
            .Build();

        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        auto shoot = [&]
        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1);
            auto response = volume.RecvWriteBlocksResponse();
            return response->GetError();
        };

        UNIT_ASSERT_VALUES_EQUAL(S_OK, shoot().GetCode());

        auto& disk = state->Disks.at("vol0");
        disk.IOMode = NProto::VOLUME_IO_ERROR_READ_ONLY;
        disk.IOModeTs = runtime->GetCurrentTime();
        disk.MuteIOErrors = true;

        volume.ReallocateDisk();
        // reallocate disk will trigger pipes reset, so reestablish connection
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        auto error = shoot();
        UNIT_ASSERT_VALUES_EQUAL(E_IO_SILENT, error.GetCode());
        UNIT_ASSERT(HasProtoFlag(error.GetFlags(), NProto::EF_SILENT));
    }

    Y_UNIT_TEST(ShouldCollectTracesForMultipartitionVolumesUponRequest)
    {
        NProto::TStorageServiceConfig config;
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();
        volume.StatVolume();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        auto request = volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1
        );
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

        volume.SendToPipe(std::move(request));

        auto response = volume.RecvWriteBlocksResponse();

        CheckForkJoin(
            response->Record.GetHeaders().GetTrace().GetLWTrace().GetTrace(),
            true);
    }

    Y_UNIT_TEST(ShouldCorrectlyCollectTracesForMultipartitionVolumesIfPartitionReturnError)
    {
        NProto::TStorageServiceConfig config;
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();
        volume.StatVolume();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        // PartitionRequestActor should return an error,
        // to do this we will try to write data to disk using a buffer of the
        // incorrect size
        TString data(10u, 1);
        auto request = volume.CreateWriteBlocksLocalRequest(
            TBlockRange64::MakeClosedInterval(0, 1024 * 5),
            clientInfo.GetClientId(),
            data
        );
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

        volume.SendToPipe(std::move(request));

        auto response = volume.RecvWriteBlocksLocalResponse();

        UNIT_ASSERT(FAILED(response->GetStatus()));

        const auto& trace = response->Record.GetHeaders()
                                .GetTrace()
                                .GetLWTrace()
                                .GetTrace()
                                .GetEvents();
        UNIT_ASSERT_C(
            FindIf(
                trace.begin(),
                trace.end(),
                [](const auto& e)
                { return e.GetName() == "Join"; }) != trace.end(),
            "No Join found");
    }

    Y_UNIT_TEST(ShouldCollectTracesForSinglePartitionVolumesUponRequest)
    {
        NProto::TStorageServiceConfig storageServiceConfig;

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        auto request = volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1
        );
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

        volume.SendToPipe(std::move(request));

        auto response = volume.RecvWriteBlocksResponse();

        CheckForkJoin(
            response->Record.GetHeaders().GetTrace().GetLWTrace().GetTrace(),
            true);
    }

    Y_UNIT_TEST(ShouldCollectTracesForSinglePartitionVolumesIfRequestWasRejectedByVolume)
    {
        auto runtime = PrepareTestActorRuntime({});

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();

        volume.RebootTablet();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        auto request = volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1
        );
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

        volume.SendToPipe(std::move(request));

        auto response = volume.RecvWriteBlocksResponse();

        UNIT_ASSERT_VALUES_UNEQUAL(
            0,
            response->Record.GetHeaders()
                .GetTrace()
                .GetLWTrace()
                .GetTrace()
                .GetEvents()
                .size());
    }

    Y_UNIT_TEST(ShouldCollectTracesForSinglePartitionVolumesIfRequestWasPostponedByVolume)
    {
        TThrottledVolumeTestEnv env(5, NCloud::NProto::STORAGE_MEDIA_SSD);
        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        const auto oneBlock = TBlockRange64::MakeOneBlock(0);

        volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 1);
        TEST_QUICK_RESPONSE_VOLUME_EVENT(
            runtime,
            DescribeBlocks,
            S_OK
        );

        for (ui32 i = 0; i < 19; ++i) {
            auto request = volume.CreateReadBlocksRequest(
                oneBlock,
                clientInfo.GetClientId()
            );
            request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

            volume.SendToPipe(std::move(request));

            TEST_NO_RESPONSE(runtime, ReadBlocks);
        }

        for (ui32 i = 0; i < 19; ++i) {
            auto response =
                volume.TryRecvResponse<TEvService::TEvReadBlocksResponse>(WaitTimeout);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

            UNIT_ASSERT_VALUES_UNEQUAL(
                0,
                response->Record.GetHeaders()
                    .GetTrace()
                    .GetLWTrace()
                    .GetTrace()
                    .GetEvents()
                    .size());
        }
    }

    void DoTestThatTracedRequestsAreRejectedWhenVolumesIsKilled(bool sysTabletRestart)
    {
        auto runtime = PrepareTestActorRuntime({});

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        ui32 cnt = 0;

        auto obs = [&] (TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvService::EvWriteBlocksResponse &&
                !cnt++)
            {
                if (sysTabletRestart) {
                    volume.RebootSysTablet();
                } else {
                    volume.RebootTablet();
                }
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        runtime->SetObserverFunc(obs);

        auto request = volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1
        );
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

        volume.SendToPipe(std::move(request));

        auto response = volume.RecvWriteBlocksResponse();

        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
    }

    Y_UNIT_TEST(ShouldRejectTracedRequestsIfVolumeUserActorIsKilled)
    {
        DoTestThatTracedRequestsAreRejectedWhenVolumesIsKilled(false);
    }

    Y_UNIT_TEST(ShouldRejectTracedRequestsIfVolumeSysActorIsKilled)
    {
        DoTestThatTracedRequestsAreRejectedWhenVolumesIsKilled(true);
    }

    Y_UNIT_TEST(ShouldFillThrottlerDelayFieldForDelayedRequests)
    {
        TThrottledVolumeTestEnv env(5, NProto::STORAGE_MEDIA_SSD);

        auto& runtime = env.Runtime;
        auto& volume = *env.Volume;

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        const auto oneBlock = TBlockRange64::MakeOneBlock(0);

        volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 1);
        TEST_QUICK_RESPONSE_VOLUME_EVENT(
            runtime,
            DescribeBlocks,
            S_OK
        );

        {
            volume.SendReadBlocksRequest(oneBlock, clientInfo.GetClientId());
            TEST_NO_RESPONSE(runtime, ReadBlocks);
        }

        {
            volume.SendWriteBlocksRequest(oneBlock, clientInfo.GetClientId());
            TEST_NO_RESPONSE(runtime, ReadBlocks);
        }

        {
            volume.SendDescribeBlocksRequest(oneBlock, clientInfo.GetClientId(), 1);
            TEST_NO_RESPONSE(runtime, ReadBlocks);
        }

        {
            TICK(runtime);
            auto response =
                volume.TryRecvResponse<TEvService::TEvReadBlocksResponse>(WaitTimeout);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

            UNIT_ASSERT_VALUES_UNEQUAL(
                0,
                response->Record.GetHeaders().GetThrottler().GetDelay());
        }

        {
            TICK(runtime);
            auto response =
                volume.TryRecvResponse<TEvService::TEvWriteBlocksResponse>(WaitTimeout);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

            UNIT_ASSERT_VALUES_UNEQUAL(
                0,
                response->Record.GetHeaders().GetThrottler().GetDelay());
        }

        {
            TICK(runtime);
            auto response =
                volume.TryRecvResponse<TEvVolume::TEvDescribeBlocksResponse>(WaitTimeout);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

            UNIT_ASSERT_VALUES_UNEQUAL(
                0,
                response->Record.GetHeaders().GetThrottler().GetDelay());
        }
    }

    Y_UNIT_TEST(ShouldRejectIntersectingWriteAndZeroRequests)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        TAutoPtr<IEventHandle> evPut;
        bool evPutSeen = false;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvPutResult && !evPutSeen) {
                    evPut = event.Release();
                    evPutSeen = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const auto range = TBlockRange64::MakeClosedInterval(4, 8);
        volume.SendWriteBlocksRequest(
            range,
            clientInfo.GetClientId(),
            GetBlockContent('a'));

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(true, evPutSeen);

        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(4),
                clientInfo.GetClientId(),
                GetBlockContent('b'));

            TEST_NO_RESPONSE(runtime, WriteBlocks);
        }

        {
            volume.SendZeroBlocksRequest(
                TBlockRange64::MakeClosedInterval(5, 7),
                clientInfo.GetClientId());

            TEST_NO_RESPONSE(runtime, ZeroBlocks);
        }

        {
            volume.SendWriteBlocksLocalRequest(
                range,
                clientInfo.GetClientId(),
                GetBlockContent('c'));

            TEST_NO_RESPONSE(runtime, WriteBlocksLocal);
        }

        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeClosedInterval(6, 10),
                clientInfo.GetClientId(),
                GetBlockContent('d'));

            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
        }

        {
            volume.SendWriteBlocksLocalRequest(
                TBlockRange64::MakeClosedInterval(6, 10),
                clientInfo.GetClientId(),
                GetBlockContent('e'));

            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
        }

        UNIT_ASSERT(evPut);
        runtime->Send(evPut.Release());
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        {
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        {
            auto response = volume.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        {
            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        {
            auto response = volume.ReadBlocks(range, clientInfo.GetClientId());
            const auto& bufs = response->Record.GetBlocks().GetBuffers();
            for (ui32 i = 0; i < range.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(GetBlockContent('a'), bufs[i]);
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectPendingStatVolumeRequestsIfTabletReboots)
    {
        auto runtime = PrepareTestActorRuntime();

        auto observer = [] (TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvPartition::EvWaitReadyResponse) {
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        runtime->SetObserverFunc(observer);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();

        volume.SendStatVolumeRequest();

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEventRethrow<TEvService::TEvStatVolumeResponse>(
            handle,
            TDuration::Seconds(1)
        );

        // no response since partition is not up
        UNIT_ASSERT(!handle);

        volume.RebootTablet();

        auto response = volume.RecvStatVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
    }

    Y_UNIT_TEST(ShouldRejectWritesIfReadOnlyTagIsSet)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        auto updateVolumeConfig = volume.TagUpdater(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024);

        updateVolumeConfig("read-only");

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        volume.SendWriteBlocksRequest(
            TBlockRange64::MakeOneBlock(0), clientInfo.GetClientId(), 0);

        auto response = volume.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
    }

    Y_UNIT_TEST(ShouldAcceptWritesFromCopyVolumeClientIfSourceDiskIdIsSet)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        auto updateVolumeConfig = volume.TagUpdater(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024);

        updateVolumeConfig("source-disk-id=disk-1");

        {
            auto clientInfo = CreateVolumeClientInfo(
                TString(CopyVolumeClientId),
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_LOCAL,
                0);
            volume.AddClient(clientInfo);
            volume.WaitReady();

            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId());
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));

            volume.RemoveClient(clientInfo.GetClientId());
        }

        {
            auto clientInfo = CreateVolumeClientInfo(
                TString(DMCopyVolumeClientId),
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_LOCAL,
                0);
            volume.AddClient(clientInfo);
            volume.WaitReady();

            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId());
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));

            volume.RemoveClient(clientInfo.GetClientId());
        }
    }

    Y_UNIT_TEST(ShouldRejectReadsIfSourceDiskIdIsSet)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        auto updateVolumeConfig = volume.TagUpdater(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024);

        updateVolumeConfig("source-disk-id=disk-1");

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);
        volume.WaitReady();

        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                TString(CopyVolumeClientId));
            auto response = volume.RecvReadBlocksResponse(TDuration::Zero());
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        // Should not reject reads if source disk id is not set.
        updateVolumeConfig("");
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId());
            auto response = volume.RecvReadBlocksResponse(TDuration::Zero());
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    void DoTestShouldTrackUsedBlocksIfTrackUsedTagIsSet(
        NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        auto updateVolumeConfig = volume.TagUpdater(mediaKind, 1024);

        updateVolumeConfig("");

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        auto writeBlocks = [&] (TBlockRange64 range, char fill) {
            volume.WriteBlocks(range, clientInfo.GetClientId(), fill);
        };

        auto writeBlocksLocal = [&] (TBlockRange64 range, char fill) {
            auto blockContent = GetBlockContent(fill);

            TSgList sglist;
            sglist.resize(
                range.Size(),
                {blockContent.data(), blockContent.size()}
            );
            TGuardedSgList glist(std::move(sglist));

            auto request =
                std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
            request->Record.SetStartIndex(range.Start);
            request->Record.MutableHeaders()->SetClientId(
                clientInfo.GetClientId());
            request->Record.SetBlockSize(DefaultBlockSize);
            request->Record.Sglist = glist;
            request->Record.BlocksCount = range.Size();

            volume.SendToPipe(std::move(request));

            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason()
            );
        };

        auto writeBlocksBigBuffer = [&] (TBlockRange64 range, char fill) {
            auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
            request->Record.SetStartIndex(range.Start);
            request->Record.MutableHeaders()->SetClientId(
                clientInfo.GetClientId());

            auto& buffers = *request->Record.MutableBlocks()->MutableBuffers();
            *buffers.Add() = TString(DefaultBlockSize * range.Size(), fill);

            volume.SendToPipe(std::move(request));

            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        };

        writeBlocks(TBlockRange64::WithLength(10, 20), 1);
        writeBlocks(TBlockRange64::WithLength(20, 30), 2);
        writeBlocksLocal(TBlockRange64::MakeClosedInterval(60, 69), 3);

        {
            const auto stats = volume.StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetVolumeUsedBlocksCount());
        }

        TVector<TBlockRange64> ranges;
        ranges.push_back(TBlockRange64::WithLength(0, 1));

        volume.SendUpdateUsedBlocksRequest(ranges, true);

        {
            auto response = volume.RecvUpdateUsedBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_FALSE, response->GetStatus());
        }

        updateVolumeConfig("track-used");
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        writeBlocks(TBlockRange64::MakeClosedInterval(20, 39), 4);
        writeBlocks(TBlockRange64::MakeClosedInterval(30, 59), 5);
        writeBlocksLocal(TBlockRange64::MakeClosedInterval(65, 69), 6);
        writeBlocksBigBuffer(TBlockRange64::MakeClosedInterval(300, 309), 7);

        ranges.clear();
        ranges.push_back(TBlockRange64::WithLength(100, 30));
        ranges.push_back(TBlockRange64::WithLength(200, 20));
        volume.UpdateUsedBlocks(ranges, true);

        ranges.clear();
        ranges.push_back(TBlockRange64::WithLength(110, 15));
        ranges.push_back(TBlockRange64::WithLength(210, 10));
        volume.UpdateUsedBlocks(ranges, false);

        {
            const auto stats = volume.StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(80, stats.GetVolumeUsedBlocksCount());
        }

        volume.RebootTablet();
        volume.AddClient(clientInfo);

        {
            const auto stats = volume.StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(80, stats.GetVolumeUsedBlocksCount());
        }

        auto readBlocks = [&] (ui64 blockIndex, char fill) {
            auto resp = volume.ReadBlocks(
                TBlockRange64::MakeOneBlock(blockIndex),
                clientInfo.GetClientId());
            const auto& bufs = resp->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(fill), bufs[0]);
        };

        auto readBlocksLocal = [&] (ui64 blockIndex, char fill) {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                1,
                TString::TUninitialized(DefaultBlockSize)
            );
            auto resp = volume.ReadBlocksLocal(
                TBlockRange64::MakeOneBlock(blockIndex),
                TGuardedSgList(std::move(sglist)),
                clientInfo.GetClientId()
            );
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(fill), blocks[0]);
        };

        readBlocks(10, 1);
        readBlocksLocal(10, 1);
        readBlocks(20, 4);
        readBlocksLocal(20, 4);
        readBlocks(60, 3);
        readBlocksLocal(60, 3);
        readBlocks(65, 6);
        readBlocksLocal(65, 6);
        readBlocks(300, 7);
        readBlocksLocal(300, 7);
        readBlocks(309, 7);
        readBlocksLocal(309, 7);

        updateVolumeConfig("mask-unused");
        volume.ReconnectPipe();
        volume.AddClient(clientInfo);

        readBlocks(10, 0);
        readBlocksLocal(10, 0);
        readBlocks(20, 4);
        readBlocksLocal(20, 4);
        readBlocks(60, 0);
        readBlocksLocal(60, 0);
        readBlocks(65, 6);
        readBlocksLocal(65, 6);
        readBlocks(300, 7);
        readBlocksLocal(300, 7);
        readBlocks(309, 7);
        readBlocksLocal(309, 7);
    }

    Y_UNIT_TEST(ShouldTrackUsedBlocksIfTrackUsedTagIsSetSSD)
    {
        DoTestShouldTrackUsedBlocksIfTrackUsedTagIsSet(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldTrackUsedBlocksIfTrackUsedTagIsSetHybrid)
    {
        DoTestShouldTrackUsedBlocksIfTrackUsedTagIsSet(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    Y_UNIT_TEST(ShouldTrackUsedBlocksIfTrackUsedTagIsSetHDD)
    {
        DoTestShouldTrackUsedBlocksIfTrackUsedTagIsSet(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldTrackUsedBlocksIfTrackUsedTagIsSetSSDNonreplicated)
    {
        DoTestShouldTrackUsedBlocksIfTrackUsedTagIsSet(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    void DoTestShouldFailRequestIfUpdateUsedBlocksRequestFailed(
        NProto::EStorageMediaKind mediaKind)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        auto updateVolumeConfig = volume.TagUpdater(mediaKind, 1024);

        updateVolumeConfig("track-used");

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvVolume::EvUpdateUsedBlocksRequest: {
                        auto response = std::make_unique<TEvVolume::TEvUpdateUsedBlocksResponse>(
                            MakeError(E_REJECTED, "some error")
                        );

                        runtime->Send(new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0, // flags
                            event->Cookie
                        ), 0);

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0
        );
        volume.AddClient(clientInfo);

        auto writeBlocks = [&] (TBlockRange64 range, char fill) {
            volume.SendWriteBlocksRequest(range, clientInfo.GetClientId(), fill);

            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason()
            );
        };

        auto writeBlocksLocal = [&] (TBlockRange64 range, char fill) {
            auto blockContent = GetBlockContent(fill);

            TSgList sglist;
            sglist.resize(
                range.Size(),
                {blockContent.data(), blockContent.size()}
            );
            TGuardedSgList glist(std::move(sglist));

            auto request =
                std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
            request->Record.SetStartIndex(range.Start);
            request->Record.MutableHeaders()->SetClientId(
                clientInfo.GetClientId());
            request->Record.SetBlockSize(DefaultBlockSize);
            request->Record.Sglist = glist;
            request->Record.BlocksCount = range.Size();

            volume.SendToPipe(std::move(request));

            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason()
            );
        };

        writeBlocks(TBlockRange64::MakeOneBlock(1), 1);
        writeBlocksLocal(TBlockRange64::MakeOneBlock(1), 2);
    }

    Y_UNIT_TEST(ShouldFailRequestIfUpdateUsedBlocksRequestFailedSSD)
    {
        DoTestShouldFailRequestIfUpdateUsedBlocksRequestFailed(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldFailRequestIfUpdateUsedBlocksRequestFailedHybrid)
    {
        DoTestShouldFailRequestIfUpdateUsedBlocksRequestFailed(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    Y_UNIT_TEST(ShouldFailRequestIfUpdateUsedBlocksRequestFailedHDD)
    {
        DoTestShouldFailRequestIfUpdateUsedBlocksRequestFailed(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldFailRequestIfUpdateUsedBlocksRequestFailedSSDNonreplicated)
    {
        DoTestShouldFailRequestIfUpdateUsedBlocksRequestFailed(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldSupportMultipleClientsWithSameClientId)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        TVolumeClient volumeClient1(*runtime);
        TVolumeClient volumeClient2(*runtime);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volumeClient1.AddClient(clientInfo);
        volumeClient2.AddClient(clientInfo);

        volumeClient1.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);
        volumeClient2.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);

        {
            volumeClient1.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1);
            auto response = volumeClient1.RecvWriteBlocksResponse();

            UNIT_ASSERT_VALUES_EQUAL(response->GetStatus(), E_BS_INVALID_SESSION);
        }

        {
            volumeClient1.SendAddClientRequest(clientInfo);
            auto response = volumeClient1.RecvAddClientResponse();

            UNIT_ASSERT_VALUES_EQUAL(response->GetStatus(), E_REJECTED);
        }

        volumeClient1.RemoveClient(clientInfo.GetClientId());

        // Removing one pipe must persist the remaining logical client rather
        // than deleting its DB row.
        volume.RebootTablet();
        volume.WaitReady();

        // Check the state loaded from local DB before sending a new AddClient.
        // Otherwise AddClient could recreate the missing row and make this
        // test pass with an unconditional db.RemoveClient as well.
        volume.SendStatVolumeRequest(
            TString(),
            TVector<TString>(),
            true   // noPartition
        );
        {
            auto response = volume.RecvStatVolumeResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

            const auto& clients = response->Record.GetClients();
            UNIT_ASSERT_VALUES_EQUAL(1, clients.size());
            UNIT_ASSERT_VALUES_EQUAL(
                clientInfo.GetClientId(),
                clients[0].GetClientId());
        }

        volumeClient1.ReconnectPipe();
        volumeClient2.ReconnectPipe();
        volumeClient2.AddClient(clientInfo);

        volumeClient2.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);

        volumeClient1.AddClient(clientInfo);
        volumeClient1.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);

        {
            volumeClient2.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(),
                1);
            auto response = volumeClient1.RecvWriteBlocksResponse();

            UNIT_ASSERT_VALUES_EQUAL(response->GetStatus(), E_BS_INVALID_SESSION);
        }
    }

    Y_UNIT_TEST(CheckBlobLoadedMetrics)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        NBlobMetrics::TBlobLoadMetrics volumeMetrics;
        auto obs = [&volumeMetrics] (TAutoPtr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() == TEvStatsService::EvVolumePartCounters) {
                TEvStatsService::TVolumePartCounters* msg =
                    ev->Get<TEvStatsService::TEvVolumePartCounters>();
                volumeMetrics += msg->BlobLoadMetrics;
            }
            return TTestActorRuntime::DefaultObserverFunc(ev);
        };

        runtime->SetObserverFunc(obs);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        volume.WriteBlocks(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1);
        volume.ReadBlocks(
            TBlockRange64::WithLength(0, 512),
            clientInfo.GetClientId());

        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(volumeMetrics.PoolKind2TabletOps.size(), 1);

        NBlobMetrics::TBlobLoadMetrics::TTabletMetric commonMetrics;
        for (const auto& metric: volumeMetrics.PoolKind2TabletOps.begin()->second) {
            commonMetrics += metric.second;
        }

        UNIT_ASSERT_VALUES_EQUAL(commonMetrics.ReadOperations.ByteCount, 512 * 4096);
        UNIT_ASSERT_VALUES_EQUAL(commonMetrics.ReadOperations.Iops, 1);
        UNIT_ASSERT_GT(commonMetrics.WriteOperations.ByteCount, 1024 * 4096);
        UNIT_ASSERT_GT(commonMetrics.WriteOperations.Iops, 1);
    }

    Y_UNIT_TEST(ShouldSupportMetadataRebuildForSinglePartitionVolumes)
    {
        CheckRebuildMetadata(1, 0);
    }

    Y_UNIT_TEST(ShouldSupportMetadataRebuildForMultiPartitionVolumes)
    {
        CheckRebuildMetadata(3, 2);
    }

    Y_UNIT_TEST(ShouldHandlePartitionRestartsForMetadataRebuild)
    {
        NProto::TStorageServiceConfig config;
        config.SetMinChannelCount(4);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            3,          // partition count
            2
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(v.GetBlocksCount(), 3 * 7 * 1024);
            UNIT_ASSERT_VALUES_EQUAL(v.GetPartitionsCount(), 3);
        }

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            false);
        volume.AddClient(clientInfo);

        volume.WriteBlocksLocal(
            TBlockRange64::WithLength(0, 1024 * 3 * 7),
            clientInfo.GetClientId(),
            GetBlockContent(1)
        );

        ui32 cnt = 0;
        bool allowPoison = true;

        auto obs = [&] (TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvVolume::EvRebuildMetadataResponse &&
                ++cnt == 1 &&
                allowPoison)
            {
                runtime->Send(
                    new IEventHandle(ev->Sender, ev->Sender, new TEvents::TEvPoisonPill()));
            }

            return TTestActorRuntime::DefaultObserverFunc(ev);
        };

        runtime->SetObserverFunc(obs);

        {
            auto response = volume.RebuildMetadata(NProto::ERebuildMetadataType::BLOCK_COUNT, 10);

            volume.SendGetRebuildMetadataStatusRequest();
            auto progress = volume.RecvGetRebuildMetadataStatusResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, progress->Record.GetError().GetCode());
        }

        {
            allowPoison = false;

            // run metadata rebuild again
            auto response = volume.RebuildMetadata(NProto::ERebuildMetadataType::BLOCK_COUNT, 10);

            auto progress = volume.GetRebuildMetadataStatus();
            UNIT_ASSERT_VALUES_EQUAL(21, progress->Record.GetProgress().GetProcessed());
            UNIT_ASSERT_VALUES_EQUAL(21, progress->Record.GetProgress().GetTotal());
            UNIT_ASSERT_VALUES_EQUAL(true, progress->Record.GetProgress().GetIsCompleted());
        }
    }

    Y_UNIT_TEST(ShouldSetClientIdWhenAddingNewClient)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        TVolumeClient volumeClient(*runtime);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volumeClient.AddClient(clientInfo);

        {
            volumeClient.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(), 1);

            auto response = volumeClient.RecvWriteBlocksResponse();
            const auto& error = response->GetError();
            UNIT_ASSERT_C(FAILED(error.GetCode()), "No Error returned");
            UNIT_ASSERT_C(
                error.GetMessage().find(clientInfo.GetClientId()) != std::string::npos,
                "No client id in error");
        }
    }

    Y_UNIT_TEST(ShouldCleanupWriteAndZeroRequestsInFlightUponUndelivery)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);

        bool undeliver = true;
        TActorId volumeActorId;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvVolume::EvWaitReadyResponse) {
                    volumeActorId = event->Sender;
                } else if (event->Sender == volumeActorId &&
                    event->GetTypeRewrite() == TEvService::EvWriteBlocksRequest &&
                    undeliver)
                {
                    auto sendTo = event->Sender;
                    runtime->Send(
                        new IEventHandle(
                            sendTo,
                            sendTo,
                            event->ReleaseBase().Release(),
                            0,
                            event->Cookie,
                            nullptr),
                        0);
                    undeliver = false;
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        volume.SendWriteBlocksRequest(
            TBlockRange64::MakeClosedInterval(4, 8),
            clientInfo.GetClientId());

        auto response = volume.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

        volume.WriteBlocks(
            TBlockRange64::MakeClosedInterval(1, 4),
            clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldWaitRequestsInFlightUponReallocate)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024
        );

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        std::unique_ptr<IEventHandle> writeDeviceBlocksRes;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvDiskAgent::EvWriteDeviceBlocksResponse: {
                        writeDeviceBlocksRes.reset(event.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.SendWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            2
        );

        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&] {
                return writeDeviceBlocksRes != nullptr;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(10));
        }

        UNIT_ASSERT(writeDeviceBlocksRes);

        volume.SendReallocateDiskRequest();
        volume.SendReallocateDiskRequest();

        TEST_NO_RESPONSE_VOLUME_EVENT(runtime, ReallocateDisk);

        runtime->Send(writeDeviceBlocksRes.release());

        {
            TDispatchOptions options;
            options.FinalEvents = {
                TDispatchOptions::TFinalEventCondition(
                    TEvVolume::EvReallocateDiskResponse, 2)
            };
            runtime->DispatchEvents(options, TDuration::Seconds(10));
        }
    }

    Y_UNIT_TEST(ShouldAllocateLocalSSD)
    {
        NProto::TStorageServiceConfig config;
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_LOCAL);

        volume.WaitReady();

        UNIT_ASSERT(state->Disks.contains("vol0"));

        const auto& disk = state->Disks["vol0"];
        UNIT_ASSERT_VALUES_EQUAL("", disk.PoolName);
        UNIT_ASSERT_EQUAL(
            NCloud::NProto::STORAGE_MEDIA_SSD_LOCAL,
            disk.MediaKind);
    }

    Y_UNIT_TEST(ShouldIncrementExternaBootTimeoutWhenBootFails)
    {
        auto minTimeout = TDuration::Seconds(1);
        auto timeoutIncrement = TDuration::MilliSeconds(500);
        NProto::TStorageServiceConfig config;
        config.SetMinExternalBootRequestTimeout(minTimeout.MilliSeconds());
        config.SetExternalBootRequestTimeoutIncrement(timeoutIncrement.MilliSeconds());
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);

        TActorId volumeActorId;

        bool firstAttempt = true;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvHiveProxy::EvBootExternalRequest) {
                    const auto* msg =
                        event->Get<TEvHiveProxy::TEvBootExternalRequest>();
                    if (firstAttempt) {
                        UNIT_ASSERT_VALUES_EQUAL(minTimeout, msg->RequestTimeout);

                        auto sendTo = event->Sender;
                        auto response =
                            std::make_unique<TEvHiveProxy::TEvBootExternalResponse>(
                                MakeKikimrError(
                                    NKikimrProto::EReplyStatus::TRYLATER,
                                    "Timeout"));
                        runtime->Send(
                            new IEventHandle(
                                sendTo,
                                sendTo,
                                response.release(),
                                0,
                                event->Cookie,
                                nullptr),
                            0);
                        firstAttempt = false;
                        return TTestActorRuntime::EEventAction::DROP;
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(
                            minTimeout + timeoutIncrement,
                            msg->RequestTimeout);
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.UpdateVolumeConfig();
        volume.WaitReady();
    }

    Y_UNIT_TEST(ShouldStartPartitionIfBootSuggestIsOutdated)
    {
        NProto::TStorageServiceConfig config;

        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        TActorId volumeActorId;
        TActorId partActorId;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvWaitReadyResponse: {
                        partActorId = event->Sender;
                        break;
                    }
                    case TEvHiveProxy::EvBootExternalResponse: {
                        auto* msg = event->Get<TEvHiveProxy::TEvBootExternalResponse>();
                        auto* suggestedGeneration =
                            const_cast<ui32*>(&msg->SuggestedGeneration);
                        *suggestedGeneration = 1;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.UpdateVolumeConfig();
        volume.WaitReady();
        UNIT_ASSERT(partActorId);

        auto sender = runtime->AllocateEdgeActor();
        runtime->Send(
            new IEventHandle(partActorId, sender, new TEvents::TEvPoisonPill()));
        volume.WaitReady();
    }

    Y_UNIT_TEST(ShouldStartFreshBlocksWriterOnlyForPartitionTablet)
    {
        const auto runTest = [](TTabletTypes::EType tabletType)
        {
            NProto::TStorageServiceConfig config;
            config.SetFreshBlocksWriterEnabled(true);

            auto runtime = PrepareTestActorRuntime(config);
            TVolumeClient volume(*runtime);

            ui32 freshBlocksWriterWaitReadyRequests = 0;

            runtime->SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    switch (event->GetTypeRewrite()) {
                        case TEvHiveProxy::EvBootExternalResponse: {
                            auto* msg = event->Get<
                                TEvHiveProxy::TEvBootExternalResponse>();
                            auto* storageInfo = const_cast<TTabletStorageInfo*>(
                                msg->StorageInfo.Get());
                            storageInfo->TabletType = tabletType;
                            break;
                        }
                        case NFreshBlocksWriter::TEvFreshBlocksWriter::
                            EvWaitReadyRequest: {
                            ++freshBlocksWriterWaitReadyRequests;
                            break;
                        }
                    }

                    return TTestActorRuntime::DefaultObserverFunc(event);
                });

            volume.UpdateVolumeConfig();
            volume.WaitReady();

            return freshBlocksWriterWaitReadyRequests;
        };

        {
            const auto freshWaitReadyRequests =
                runTest(TTabletTypes::BlockStorePartition);

            UNIT_ASSERT_VALUES_UNEQUAL(0, freshWaitReadyRequests);
        }

        {
            const auto freshWaitReadyRequests =
                runTest(TTabletTypes::BlockStorePartition2);

            UNIT_ASSERT_VALUES_EQUAL(0, freshWaitReadyRequests);
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyCalculateDiskRegistryPartitionParameters)
    {
        const auto expectedBlockCount = DefaultDeviceBlockSize * DefaultDeviceBlockCount
            / DefaultBlockSize;
        const auto expectedDeviceCount = 3;

        std::unique_ptr<TTestActorRuntime> runtime;
        std::unique_ptr<TVolumeClient> client;

        NProto::TStorageServiceConfig storageServiceConfig;
        NProto::TFeaturesConfig featuresConfig;

        struct TVolumeParamValue
        {
            TString value;
            uint64_t ttlMs;
        };

        const auto initVolume = [&] (NProto::EStorageMediaKind mediaKind,
                                     TString tags = "",
                                     TMaybe<TVolumeParamValue> timeoutOverride = {})
        {
            runtime = PrepareTestActorRuntime(
                storageServiceConfig,
                {},
                featuresConfig);

            client = std::make_unique<TVolumeClient>(*runtime);

            client->UpdateVolumeConfig(
                0,
                0,
                0,
                0,
                false,
                1,
                mediaKind,
                expectedDeviceCount * expectedBlockCount,
                "vol0",
                "cloud",
                "folder",
                1,
                0,
                std::move(tags));

            if (timeoutOverride) {
                NProto::TUpdateVolumeParamsMapValue protoParam;
                protoParam.SetValue(timeoutOverride->value);
                protoParam.SetTtlMs(timeoutOverride->ttlMs);

                THashMap<TString, NProto::TUpdateVolumeParamsMapValue> volumeParams {
                    {"max-timed-out-device-state-duration", protoParam}
                };

                client->UpdateVolumeParams("vol0", volumeParams);
            }

            client->WaitReady();
        };

        {

            initVolume(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        const auto reliableMediaKinds = {
            NProto::STORAGE_MEDIA_SSD_MIRROR2,
            NProto::STORAGE_MEDIA_SSD_MIRROR3
        };

        for (auto mediaKind: reliableMediaKinds) {
            initVolume(mediaKind);

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                TDuration::Max().MilliSeconds(),
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        auto* feature = featuresConfig.AddFeatures();
        feature->SetName("MaxTimedOutDeviceStateDuration");
        feature->SetValue("1m");
        auto* wl = feature->MutableWhitelist();
        wl->AddFolderIds("folder");

        // default value
        {
            initVolume(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                60'000,
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        for (auto mediaKind: reliableMediaKinds) {
            initVolume(mediaKind);

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                TDuration::Max().MilliSeconds(),
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        // invalid tag value
        {
            initVolume(
                NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                "max-timed-out-device-state-duration=broken-duration");

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                60'000,
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        // valid tag value
        {
            initVolume(
                NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                "max-timed-out-device-state-duration=30s");

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                30'000,
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        for (auto mediaKind: reliableMediaKinds) {
            initVolume(mediaKind, "max-timed-out-device-state-duration=30s");

            const auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                30'000,
                stats.GetMaxTimedOutDeviceStateDuration());
        }

        // override
        {
            initVolume(
                NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                "max-timed-out-device-state-duration=30s",
                TVolumeParamValue{"10s",3*UpdateCountersInterval.MilliSeconds()});

            auto stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                10'000,
                stats.GetMaxTimedOutDeviceStateDuration());

            // override persists after reboot

            // FIXME: scheduled events stop working after some time after reboot
            /*
            client->RebootTablet();
            client->WaitReady();
            */

            runtime->AdvanceCurrentTime(UpdateCountersInterval);
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            client->WaitReady();

            stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                10'000,
                stats.GetMaxTimedOutDeviceStateDuration());

            // override expiration

            runtime->AdvanceCurrentTime(2*UpdateCountersInterval);
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            client->WaitReady();

            stats = client->StatVolume()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                30'000,
                stats.GetMaxTimedOutDeviceStateDuration());
        }
    }

    Y_UNIT_TEST(ShouldStoreResyncIndex)
    {
        const auto blocksPerDevice =
            DefaultDeviceBlockCount * DefaultDeviceBlockSize / DefaultBlockSize;

        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        // creating a nonreplicated disk
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blocksPerDevice
        );

        volume.WaitReady();

        ui32 resyncProgressCounter = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->Recipient == MakeStorageStatsServiceId()
                    && event->GetTypeRewrite() == TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg = event->Get<TEvStatsService::TEvVolumeSelfCounters>();
                    resyncProgressCounter =
                        msg->VolumeSelfCounters->Simple.ResyncProgress.Value;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        volume.SendToPipe(
            std::make_unique<TEvVolume::TEvUpdateResyncState>(blocksPerDevice / 2));
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>()
        );
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(50, resyncProgressCounter);
    }

    void DoTestShouldForwardRequestsToMirroredPartitionDuringResync(
        std::shared_ptr<TRdmaClientTest> rdmaClient,
        TString tags)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetUseMirrorResync(true);
        config.SetForceMirrorResync(true);
        if (rdmaClient) {
            config.SetUseRdma(true);
            config.SetUseNonreplicatedRdmaActor(true);
        }
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(
            config,
            state,
            {}, // featuresConfig
            rdmaClient);

        ui64 writeRequests = 0;
        TAutoPtr<IEventHandle> evResyncFinished;

        auto obs = [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvVolume::EvResyncFinished) {
                // making sure that resync mode doesn't get disabled
                evResyncFinished = event.Release();
                return true;
            }

            if (event->Recipient == MakeStorageStatsServiceId()
                    && event->GetTypeRewrite() == TEvStatsService::EvVolumePartCounters)
            {
                auto* msg = event->Get<TEvStatsService::TEvVolumePartCounters>();

                writeRequests +=
                    msg->DiskCounters->RequestCounters.WriteBlocks.Count;
            }

            return false;
        };

        runtime->SetEventFilter(obs);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024,
            "vol0",
            "cloud",
            "folder",
            1,  // partitionCount
            0,  // blocksPerStripe
            std::move(tags));

        volume.WaitReady();

        auto stat = volume.StatVolume();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        const auto& replicas = stat->Record.GetVolume().GetReplicas();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());

        UNIT_ASSERT_VALUES_EQUAL(2, replicas.size());
        UNIT_ASSERT_VALUES_EQUAL(1, replicas[0].DevicesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "transport1",
            replicas[0].GetDevices(0).GetTransportId());
        UNIT_ASSERT_VALUES_EQUAL(1, replicas[1].DevicesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "transport2",
            replicas[1].GetDevices(0).GetTransportId());

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& v = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, v.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                v.GetDevices(0).GetTransportId()
            );

            UNIT_ASSERT_VALUES_EQUAL(2, v.ReplicasSize());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(0).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport1",
                v.GetReplicas(0).GetDevices(0).GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(1).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2",
                v.GetReplicas(1).GetDevices(0).GetTransportId());
        }

        if (rdmaClient) {
            UNIT_ASSERT_VALUES_EQUAL(1, rdmaClient->InitAllEndpoints());
        }

        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);

        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(3, writeRequests);

        auto resp = volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId());
        const auto& bufs = resp->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), bufs[0]);

        while (!evResyncFinished) {
            runtime->DispatchEvents({}, TDuration::Seconds(1));
        }

        runtime->Send(evResyncFinished.Release());

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldForwardRequestsToMirroredPartitionDuringResync)
    {
        DoTestShouldForwardRequestsToMirroredPartitionDuringResync(nullptr, "");
    }

    Y_UNIT_TEST(ShouldForwardRequestsToMirroredPartitionDuringResyncRdma)
    {
        auto rdmaClient = std::make_shared<TRdmaClientTest>();
        TString tags;
        // NBS-3786#63baeaf302dcf2032262746b
        // tags = "use-rdma";
        DoTestShouldForwardRequestsToMirroredPartitionDuringResync(
            rdmaClient,
            tags);
    }

    Y_UNIT_TEST(ShouldCreateResyncActorIfClientIdChanges)
    {
        NProto::TStorageServiceConfig config;
        config.SetUseMirrorResync(true);
        config.SetForceMirrorResync(false);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024
        );

        volume.WaitReady();

        ui32 resyncStartedCounter = 0;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->Recipient == MakeStorageStatsServiceId()
                        && event->GetTypeRewrite() == TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg = event->Get<TEvStatsService::TEvVolumeSelfCounters>();

                    resyncStartedCounter =
                        msg->VolumeSelfCounters->Simple.ResyncStarted.Value;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        NProto::TVolumeClientInfo clientInfo;
        clientInfo.SetClientId("client-vasya");
        clientInfo.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
        clientInfo.SetMountSeqNumber(0);
        clientInfo.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(0, resyncStartedCounter);

        volume.AddClient(clientInfo);
        volume.ReconnectPipe();
        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should start if client id changes from "" to str
            UNIT_ASSERT(v.GetResyncInProgress());
        }

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, resyncStartedCounter);

        clientInfo.SetClientId("client-petya");
        clientInfo.SetMountSeqNumber(1);

        volume.AddClient(clientInfo);
        volume.ReconnectPipe();
        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should start if client id changes from str to another str
            UNIT_ASSERT(v.GetResyncInProgress());
        }

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, resyncStartedCounter);

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldCreateResyncActorAfterVolumeReboot)
    {
        NProto::TStorageServiceConfig config;
        config.SetUseMirrorResync(true);
        config.SetForceMirrorResync(false);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024
        );

        volume.WaitReady();

        NProto::TVolumeClientInfo clientInfo;
        clientInfo.SetClientId("client-vasya");
        clientInfo.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
        clientInfo.SetMountSeqNumber(0);
        clientInfo.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

        auto obs = [] (TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() == TEvVolume::EvResyncFinished) {
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };
        auto original = runtime->SetObserverFunc(obs);

        volume.AddClient(clientInfo);
        volume.ReconnectPipe();
        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should start if client id changes from "" to str
            UNIT_ASSERT(v.GetResyncInProgress());
        }

        runtime->SetObserverFunc(original);
        volume.RebootTablet();
        volume.AddClient(clientInfo);
        volume.WaitReady();

        /*
        // TODO: learn how to set observer func after tablet reboot and before
        // any events are processed by tablet actor
        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should be active after reboot
            UNIT_ASSERT(v.GetResyncInProgress());
        }

        volume.SendToPipe(std::make_unique<TEvVolume::TEvResyncFinished>());
        */

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should be inactive after EvResyncFinished
            UNIT_ASSERT(!v.GetResyncInProgress());
        }

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldCreateResyncActorIfClientIsAbsentForSomeTime)
    {
        NProto::TStorageServiceConfig config;
        config.SetUseMirrorResync(true);
        config.SetForceMirrorResync(false);
        config.SetResyncAfterClientInactivityInterval(60'000);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024
        );

        volume.WaitReady();

        NProto::TVolumeClientInfo clientInfo;
        clientInfo.SetClientId("client-vasya");
        clientInfo.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
        clientInfo.SetMountSeqNumber(0);
        clientInfo.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

        volume.AddClient(clientInfo);
        volume.ReconnectPipe();
        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should start if client id changes from "" to str
            UNIT_ASSERT(v.GetResyncInProgress());
        }

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvVolume::EvResyncFinished);
        runtime->DispatchEvents(options);

        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(
            config.GetResyncAfterClientInactivityInterval()));

        auto obs = [] (TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() == TEvVolume::EvResyncFinished) {
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };
        runtime->SetObserverFunc(obs);

        volume.AddClient(clientInfo);
        volume.ReconnectPipe();
        volume.WaitReady();
        {
            auto stat = volume.StatVolume();
            const auto& v = stat->Record.GetVolume();
            // resync should start after client inactivity interval
            UNIT_ASSERT(v.GetResyncInProgress());
        }

        volume.RemoveClient(clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldVolumeInfo)
    {
        NProto::TStorageServiceConfig config;
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);

        volume.WaitReady();

        auto stat = volume.GetVolumeInfo();
        const auto& devices = stat->Record.GetVolume().GetDevices();
        UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
        UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());
    }

    Y_UNIT_TEST(ShouldTidyUpStoppedPartitionsOnManualRequest)
    {
        NProto::TStorageServiceConfig config;
        config.SetAllowTidyUpPartitionMode(true);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0, 0, 0, 0, false, 1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            1024, "vol0", "cloud", "folder", 2);
        const auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL, false);
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());
        volume.RebootTablet();
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        ui32 boots = 0;
        ui32 stops = 0;
        ui32 reboots = 0;
        runtime->SetEventFilter([&](auto&, auto& event) {
            if (event->GetTypeRewrite() == TEvents::TEvPoisonPill::EventType &&
                event->Sender == event->GetRecipientRewrite())
            {
                ++reboots;
            }
            if (event->GetTypeRewrite() == TEvPartition::EvWaitReadyResponse) {
                ++boots;
            }
            if (event->GetTypeRewrite() == TEvBootstrapper::EvStop) {
                ++stops;
            }
            return false;
        });
        const auto tidyUp = [&](bool shouldStart) {
            const auto response = volume.TidyUpPartitions("vol0");
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
            if (shouldStart) {
                runtime->WaitFor("manual tidy-up completed", [&] {
                    return reboots == 1 && boots == 2 && stops == 2;
                });
            } else {
                runtime->DispatchEvents({}, TDuration::Seconds(1));
            }
            volume.ReconnectPipe();
        };
        // Both runs start idle partitions even after the persistent flag was
        // reset, and completion from the previous run must not be reused.
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            boots = stops = reboots = 0;
            tidyUp(true);
            UNIT_ASSERT_VALUES_EQUAL(1, reboots);
            UNIT_ASSERT_VALUES_EQUAL(2, boots);
            UNIT_ASSERT_VALUES_EQUAL(2, stops);
        }

        volume.AddClient(clientInfo);
        volume.WaitReady();
        boots = stops = reboots = 0;
        tidyUp(false);
        UNIT_ASSERT_VALUES_EQUAL(0, reboots);
        UNIT_ASSERT_VALUES_EQUAL(0, boots);
        UNIT_ASSERT_VALUES_EQUAL(0, stops);
    }

    Y_UNIT_TEST(ShouldResumeManualTidyUpAfterVolumeRestart)
    {
        NProto::TStorageServiceConfig config;
        config.SetAllowTidyUpPartitionMode(true);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.RebootTablet();
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        bool holdCompletion = true;
        ui32 boots = 0;
        ui32 stops = 0;
        ui32 completions = 0;
        runtime->SetEventFilter([&](auto&, auto& event) {
            boots += event->GetTypeRewrite() == TEvPartition::EvWaitReadyResponse;
            stops += event->GetTypeRewrite() == TEvBootstrapper::EvStop;
            if (event->GetTypeRewrite() == TEvPartition::EvTidyUpCompleted) {
                ++completions;
                return holdCompletion;
            }
            return false;
        });
        volume.TidyUpPartitions("vol0");
        runtime->WaitFor("held manual tidy-up completion", [&] {
            return boots == 1 && completions == 1;
        });
        UNIT_ASSERT_VALUES_EQUAL(1, boots);
        UNIT_ASSERT_VALUES_EQUAL(1, completions);
        UNIT_ASSERT_VALUES_EQUAL(0, stops);

        // The manual request must survive a restart without any client mount.
        holdCompletion = false;
        boots = stops = completions = 0;
        volume.RebootTablet();
        runtime->WaitFor("resumed manual tidy-up completed", [&] {
            return boots == 1 && completions != 0 && stops == 2;
        });
        UNIT_ASSERT_VALUES_EQUAL(1, boots);
        UNIT_ASSERT(completions);
        // Stop the old partition on reboot, then the resumed one on completion.
        UNIT_ASSERT_VALUES_EQUAL(2, stops);

        // Completion must also persistently clear StartPartitionsNeeded.
        boots = completions = 0;
        volume.RebootTablet();
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(0, boots);
        UNIT_ASSERT_VALUES_EQUAL(0, completions);
    }

    Y_UNIT_TEST(ShouldRestartTidyUpPartitionsOnClientMount)
    {
        NProto::TStorageServiceConfig config;
        config.SetAllowTidyUpPartitionMode(true);
        config.SetFreshBlocksWriterEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            1024, "vol0", "cloud", "folder", 2, 512);
        const auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL, false);
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        TAutoPtr<IEventHandle> completion;
        TVector<TAutoPtr<IEventHandle>> ready;
        ui32 stops = 0;
        ui32 boots = 0;
        ui32 readResponses = 0;
        bool holdReady = false;
        bool holdCompletion = true;
        runtime->SetEventFilter(
            [&](auto&, auto& event)
            {
                if (holdCompletion &&
                    event->GetTypeRewrite() == TEvPartition::EvTidyUpCompleted)
                {
                    completion = event.Release();
                    return true;
                }
                stops += event->GetTypeRewrite() == TEvBootstrapper::EvStop;
                if (event->GetTypeRewrite() ==
                    TEvPartition::EvWaitReadyResponse) {
                    ++boots;
                    if (holdReady) {
                        ready.emplace_back(event.Release());
                        return true;
                    }
                }
                if (event->GetTypeRewrite() ==
                        TEvService::EvReadBlocksResponse &&
                    event->GetRecipientRewrite() == volume.GetSender())
                {
                    ++readResponses;
                }
                return false;
            });
        volume.RebootTablet();
        runtime->WaitFor("ready tidy-up partitions", [&] {
            return boots == 2 && bool(completion);
        });
        UNIT_ASSERT(completion);
        const auto oldTabletId =
            completion->Get<TEvPartition::TEvTidyUpCompleted>()->TabletId;
        stops = boots = 0;
        holdReady = true;
        volume.AddClient(clientInfo);
        runtime->WaitFor("replacement partitions", [&] {
            return stops == 2 && ready.size() == 2;
        });
        UNIT_ASSERT_VALUES_EQUAL(2, stops);
        UNIT_ASSERT(!ready.empty());

        // I/O is rejected until replacement partitions are ready.
        volume.SendReadBlocksRequest(
            TBlockRange64::MakeOneBlock(0), clientInfo.GetClientId());
        auto response = volume.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED, response->Record.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, readResponses);
        holdReady = false;
        for (auto& event: ready) {
            runtime->Send(event.Release());
        }
        volume.WaitReady();
        volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0), clientInfo.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL(2, readResponses);
        const auto bootCount = boots;

        // Further mounts do not restart partitions again.
        volume.AddClient(clientInfo);
        volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(512), clientInfo.GetClientId());
        UNIT_ASSERT_VALUES_EQUAL(2, stops);
        UNIT_ASSERT_VALUES_EQUAL(bootCount, boots);

        // A report from the previous tidy-up run cannot stop active partitions.
        holdCompletion = false;
        volume.SendToPipe(
            std::make_unique<TEvPartition::TEvTidyUpCompleted>(oldTabletId));
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(2, stops);
        volume.ReadBlocks(
            TBlockRange64::MakeOneBlock(0), clientInfo.GetClientId());
    }

    Y_UNIT_TEST(ShouldRestartTidyUpWhenClientArrivesDuringBoot)
    {
        for (const bool factoryCreated: {false, true}) {
            NProto::TStorageServiceConfig config;
            config.SetAllowTidyUpPartitionMode(true);
            auto runtime = PrepareTestActorRuntime(config);
            TVolumeClient volume(*runtime);
            volume.UpdateVolumeConfig();
            const auto clientInfo = CreateVolumeClientInfo(
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_LOCAL, false);
            volume.AddClient(clientInfo);
            volume.RemoveClient(clientInfo.GetClientId());
            TAutoPtr<IEventHandle> boot;
            ui32 stops = 0;
            bool holdBoot = true;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    const bool bootEvent =
                        factoryCreated
                            ? event->GetTypeRewrite() ==
                                      TEvBootstrapper::EvStatus &&
                                  event->template Get<
                                           TEvBootstrapper::TEvStatus>()
                                          ->Status == TEvBootstrapper::STARTED
                            : event->GetTypeRewrite() ==
                                  TEvHiveProxy::EvBootExternalResponse;
                    if (holdBoot && bootEvent) {
                        boot = event.Release();
                        return true;
                    }
                    if (event->GetTypeRewrite() ==
                        TEvPartition::EvTidyUpCompleted) {
                        return true;
                    }
                    stops += event->GetTypeRewrite() == TEvBootstrapper::EvStop;
                    return false;
                });
            volume.RebootTablet();
            runtime->WaitFor("held partition boot", [&] { return bool(boot); });
            UNIT_ASSERT(boot);
            stops = 0;
            holdBoot = false;
            volume.AddClient(clientInfo);
            volume.WaitReady();
            UNIT_ASSERT_VALUES_EQUAL(factoryCreated ? 1 : 0, stops);
            runtime->Send(boot.Release());
            volume.ReadBlocks(
                TBlockRange64::MakeOneBlock(0), clientInfo.GetClientId());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(factoryCreated ? 1 : 0, stops);
        }
    }

    Y_UNIT_TEST(ShouldKeepPartitionsForManualMaintenanceAfterGc)
    {
        enum EOperation
        {
            FullCompaction,
            CompactRange,
            CheckRange,
            ScanDisk,
            RebuildMetadata,
        };
        struct TTestCase
        {
            EOperation Operation;
            bool TidyUpEnabled;
            ui32 PartitionCount;
        };
        // Each request is covered with GC and tidy-up, and with direct and
        // multi-partition routing. The full Cartesian product adds no paths.
        const TTestCase cases[] = {
            {FullCompaction, false, 1}, {FullCompaction, true, 2},
            {CompactRange, false, 2}, {CompactRange, true, 1},
            {CheckRange, false, 1}, {CheckRange, true, 2},
            {ScanDisk, false, 2}, {ScanDisk, true, 1},
            {RebuildMetadata, false, 1}, {RebuildMetadata, true, 2},
        };
        for (const auto& test: cases) {
            const auto operation = test.Operation;
            const bool tidyUpEnabled = test.TidyUpEnabled;
            const ui32 partitionCount = test.PartitionCount;
            NProto::TStorageServiceConfig config;
            config.SetAllowTidyUpPartitionMode(tidyUpEnabled);
            auto runtime = PrepareTestActorRuntime(config);
            TVolumeClient volume(*runtime);
            volume.UpdateVolumeConfig(
                0, 0, 0, 0, false, 1,
                NCloud::NProto::STORAGE_MEDIA_HYBRID,
                1024, "vol0", "cloud", "folder", partitionCount, 512);
            const auto clientInfo = CreateVolumeClientInfo(
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_LOCAL, false);
            volume.AddClient(clientInfo);
            volume.WriteBlocks(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId(), 1);
            volume.RemoveClient(clientInfo.GetClientId());

            TVector<TAutoPtr<IEventHandle>> reports;
            ui32 stops = 0;
            ui32 boots = 0;
            bool holdReports = true;
            const ui32 reportType = tidyUpEnabled
                ? TEvPartition::EvTidyUpCompleted
                : TEvPartition::EvGarbageCollectorCompleted;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (holdReports &&
                        event->GetTypeRewrite() == reportType)
                    {
                        reports.emplace_back(event.Release());
                        return true;
                    }
                    boots += event->GetTypeRewrite() ==
                             TEvPartition::EvWaitReadyResponse;
                    stops += event->GetTypeRewrite() ==
                             TEvBootstrapper::EvStop;
                    return false;
                });
            volume.RebootTablet();
            runtime->WaitFor("ready partitions with held GC reports", [&] {
                return boots == partitionCount && reports.size() == partitionCount;
            });
            UNIT_ASSERT_VALUES_EQUAL(partitionCount, reports.size());
            stops = 0;

            switch (operation) {
                case FullCompaction: {
                    // Use an explicit full-disk range for striped volumes.
                    auto request = std::make_unique<
                        TEvVolume::TEvCompactRangeRequest>();
                    request->Record.SetDiskId("vol0");
                    if (partitionCount > 1) {
                        request->Record.SetBlocksCount(
                            1024 * partitionCount);
                    }
                    volume.SendToPipe(std::move(request));
                    auto response = volume.RecvCompactRangeResponse();
                    UNIT_ASSERT_C(
                        SUCCEEDED(response->GetStatus()),
                        response->GetErrorReason());
                    break;
                }
                case CompactRange:
                    volume.CompactRange(
                        TBlockRange64::MakeOneBlock(0), "manual");
                    break;
                case CheckRange:
                    volume.CheckRange("vol0", 0, 1);
                    break;
                case ScanDisk: {
                    auto request = std::make_unique<
                        TEvVolume::TEvScanDiskRequest>();
                    request->Record.SetDiskId("vol0");
                    request->Record.SetBatchSize(10);
                    volume.SendToPipe(std::move(request));
                    auto response = volume.RecvScanDiskResponse();
                    UNIT_ASSERT_C(
                        SUCCEEDED(response->GetStatus()),
                        response->GetErrorReason());
                    break;
                }
                case RebuildMetadata:
                    volume.RebuildMetadata(
                        NProto::ERebuildMetadataType::BLOCK_COUNT, 10);
                    break;
            }

            holdReports = false;
            for (auto& report: reports) {
                runtime->Send(report.Release());
            }
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(0, stops);
            volume.WaitReady();
        }
    }

    Y_UNIT_TEST(ShouldResumeTidyUpAfterPartitionRestart)
    {
        NProto::TStorageServiceConfig config;
        config.SetAllowTidyUpPartitionMode(true);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        const auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL, false);
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        TAutoPtr<IEventHandle> completion;
        ui32 reports = 0;
        ui32 boots = 0;
        ui32 stops = 0;
        bool holdCompletion = true;
        runtime->SetEventFilter(
            [&](auto&, auto& event)
            {
                if (event->GetTypeRewrite() == TEvPartition::EvTidyUpCompleted)
                {
                    ++reports;
                    if (holdCompletion) {
                        completion = event.Release();
                        return true;
                    }
                }
                boots += event->GetTypeRewrite() ==
                         TEvPartition::EvWaitReadyResponse;
                stops += event->GetTypeRewrite() == TEvBootstrapper::EvStop;
                return false;
            });
        volume.RebootTablet();
        runtime->WaitFor("ready tidy-up partition", [&] {
            return boots == 1 && bool(completion);
        });
        UNIT_ASSERT(completion);
        const auto tabletId =
            completion->Get<TEvPartition::TEvTidyUpCompleted>()->TabletId;
        UNIT_ASSERT_VALUES_EQUAL(1, reports);

        TPartitionClient partition(*runtime, 0, tabletId);
        partition.RebootTablet();
        runtime->WaitFor("tidy-up report after partition restart", [&] {
            return reports == 2;
        });
        UNIT_ASSERT_VALUES_EQUAL(2, reports);
        UNIT_ASSERT(completion);
        stops = 0;
        holdCompletion = false;
        runtime->Send(completion.Release());
        runtime->WaitFor("partition stop after tidy-up", [&] {
            return stops == 1;
        });
        UNIT_ASSERT_VALUES_EQUAL(1, stops);
    }

    Y_UNIT_TEST(ShouldWaitForCompletionFromAllPartitions)
    {
        for (const bool tidyUpEnabled: {false, true})
        {
            NProto::TStorageServiceConfig config;
            config.SetAllowTidyUpPartitionMode(tidyUpEnabled);
            auto runtime = PrepareTestActorRuntime(config);
            TVolumeClient volume(*runtime);
            volume.UpdateVolumeConfig(
                0, 0, 0, 0, false, 1, NCloud::NProto::STORAGE_MEDIA_HYBRID,
                1024, "vol0", "cloud", "folder", 2);
            const auto clientInfo = CreateVolumeClientInfo(
                NProto::VOLUME_ACCESS_READ_WRITE, NProto::VOLUME_MOUNT_LOCAL, false);
            volume.AddClient(clientInfo);
            volume.RemoveClient(clientInfo.GetClientId());
            TVector<TAutoPtr<IEventHandle>> held;
            ui32 stops = 0;
            bool holdReports = true;
            runtime->SetEventFilter([&](auto&, auto& event) {
                const auto completionEvent = tidyUpEnabled
                    ? TEvPartition::EvTidyUpCompleted
                    : TEvPartition::EvGarbageCollectorCompleted;
                if (holdReports &&
                    event->GetTypeRewrite() == completionEvent)
                {
                    held.emplace_back(event.Release());
                    return true;
                }
                stops += event->GetTypeRewrite() == TEvBootstrapper::EvStop;
                return false;
            });
            volume.RebootTablet();
            runtime->WaitFor("completion from both partitions", [&] {
                return held.size() == 2;
            });
            UNIT_ASSERT_VALUES_EQUAL(2, held.size());
            stops = 0;
            holdReports = false;
            // A duplicate report from one partition must not count for another.
            IEventBase* duplicateReport = nullptr;
            if (tidyUpEnabled) {
                duplicateReport = new TEvPartition::TEvTidyUpCompleted(
                    held[0]->Get<TEvPartition::TEvTidyUpCompleted>()->TabletId);
            } else {
                duplicateReport = new TEvPartition::TEvGarbageCollectorCompleted(
                    held[0]->Get<TEvPartition::TEvGarbageCollectorCompleted>()->
                        TabletId);
            }
            auto* duplicate = new IEventHandle(
                held[0]->Recipient, held[0]->Sender, duplicateReport);
            runtime->Send(held[0].Release());
            runtime->Send(duplicate);
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(0, stops);
            runtime->Send(held[1].Release());
            runtime->WaitFor("both partitions stopped", [&] {
                return stops == 2;
            });
            UNIT_ASSERT_VALUES_EQUAL(2, stops);
        }
    }

    Y_UNIT_TEST(ShouldIgnoreTidyUpActionWhenDisabled)
    {
        NProto::TStorageServiceConfig config;
        config.SetAllowTidyUpPartitionMode(false);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.RebootTablet();
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        ui32 boots = 0;
        ui32 tidyUpReports = 0;
        runtime->SetEventFilter([&](auto&, auto& event) {
            boots += event->GetTypeRewrite() == TEvPartition::EvWaitReadyResponse;
            tidyUpReports += event->GetTypeRewrite() == TEvPartition::EvTidyUpCompleted;
            return false;
        });
        volume.TidyUpPartitions("vol0");
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        volume.RebootTablet();
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(0, boots);
        UNIT_ASSERT_VALUES_EQUAL(0, tidyUpReports);
    }

    Y_UNIT_TEST(ShouldStartPartitionsOnce)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        bool externalBootHappened = false;
        bool garbageCollectorCompleted = false;
        bool partitionsStopped = false;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvWaitReadyResponse: {
                        externalBootHappened = true;
                        break;
                    }
                    case TEvPartition::EvGarbageCollectorCompleted: {
                        garbageCollectorCompleted = true;
                        break;
                    }
                    case TEvBootstrapper::EvStop: {
                        partitionsStopped = true;
                        break;
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig();

        UNIT_ASSERT(externalBootHappened);
        UNIT_ASSERT(garbageCollectorCompleted);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            false);

        // Flag StartPartitionsNeeded becomes true
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        // First reboot => partitions should start

        externalBootHappened = false;
        garbageCollectorCompleted = false;

        volume.RebootTablet();

        // Partitions had to start in RebootTablet
        UNIT_ASSERT(externalBootHappened);
        // Garbage collector should send success report
        UNIT_ASSERT(garbageCollectorCompleted);
        // Partitions should be stopped after gc
        UNIT_ASSERT(partitionsStopped);

        // Second reboot => partitions shouldn't start

        externalBootHappened = false;
        garbageCollectorCompleted = false;

        volume.RebootTablet();

        // Partitions hadn't start in RebootTablet
        UNIT_ASSERT(!externalBootHappened);
        UNIT_ASSERT(!garbageCollectorCompleted);

    }

    Y_UNIT_TEST(PartitionsShouldntStopAfterGcCompletedMsg)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        bool partitionsStopped = false;
        bool garbageCollectorCompleted = false;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBootstrapper::EvStop: {
                        partitionsStopped = true;
                        break;
                    }
                    case TEvPartition::EvGarbageCollectorCompleted: {
                        garbageCollectorCompleted = true;
                        break;
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig();
        volume.RebootTablet();

        partitionsStopped = false;
        garbageCollectorCompleted = false;

        volume.WaitReady();

        // gc completed msg received
        UNIT_ASSERT(garbageCollectorCompleted);
        // partitions not stopped, as were started by WaitReady()
        UNIT_ASSERT(!partitionsStopped);
    }

    Y_UNIT_TEST(PartitionsShouldntStartAgainIfAlreadyStartedForGC)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        bool externalBootHappenedRequested = false;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvWaitReadyRequest: {
                        externalBootHappenedRequested = true;
                        break;
                    }
                    case TEvPartition::EvGarbageCollectorCompleted: {
                        return true;
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            false);

        // Flag StartPartitionsNeeded becomes true
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        volume.RebootTablet();

        externalBootHappenedRequested = false;

        // Start partitions
        volume.WaitReady();

        // We filtered gc completed msg
        // So partitions should not stop after gc
        UNIT_ASSERT(!externalBootHappenedRequested);
    }

    Y_UNIT_TEST(PartitionsStartBeforeStopAfterGC)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        bool partitionsStopped = false;
        bool bootRequested = false;

        bool stoppedStatus = false;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBootstrapper::EvStatus: {
                        auto* msg = event->Get<TEvBootstrapper::TEvStatus>();
                        if (msg->Status == TEvBootstrapper::STOPPED) {
                                stoppedStatus = true;
                                return true;
                            }
                    }
                    case TEvBootstrapper::EvStop: {
                        partitionsStopped = true;
                        break;
                    }
                    case TEvHiveProxy::EvBootExternalRequest: {
                        bootRequested = true;
                        break;
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            false);

        // Flag StartPartitionsNeeded becomes true
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        volume.RebootTablet();

        UNIT_ASSERT(partitionsStopped);
        UNIT_ASSERT(stoppedStatus);

        bootRequested = false;

        // Should start partitions
        volume.SendStatVolumeRequest();
        auto response = volume.RecvStatVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

        // Partitions stopped, so should start
        UNIT_ASSERT(bootRequested);
    }

    Y_UNIT_TEST(ShouldGetStorageConfigValues)
    {
        NProto::TStorageServiceConfig config;
        config.SetCompactionRangeCountPerRun(10);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        ui32 hasStorageConfigPatchCounter = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            if (event->Recipient == MakeStorageStatsServiceId()
                    && event->GetTypeRewrite() == TEvStatsService::EvVolumeSelfCounters)
            {
                auto* msg = event->Get<TEvStatsService::TEvVolumeSelfCounters>();

                hasStorageConfigPatchCounter =
                    msg->VolumeSelfCounters->Simple.HasStorageConfigPatch.Value;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(0, hasStorageConfigPatchCounter);

        NProto::TStorageServiceConfig patch;
        patch.SetCompactionRangeCountPerRun(11);
        volume.ChangeStorageConfig(std::move(patch));

        volume.SendToPipe(
            std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1, hasStorageConfigPatchCounter);

        TVector<TString> requestedFields = {
            "CompactionRangeCountPerRun", "MaxSSDGroupWriteIops", "Unknown"};

        volume.SendStatVolumeRequest("", requestedFields);
        auto response = volume.RecvStatVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        auto mapping = response->Record.GetStorageConfigFieldsToValues();

        UNIT_ASSERT_VALUES_EQUAL(mapping.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(mapping["CompactionRangeCountPerRun"], "11");
        UNIT_ASSERT_VALUES_EQUAL(mapping["MaxSSDGroupWriteIops"], "Default");
        UNIT_ASSERT_VALUES_EQUAL(mapping["Unknown"], "Not found");
    }

    Y_UNIT_TEST(ShouldGetUseFastPathStats)
    {
        NProto::TStorageServiceConfig config;
        auto runtime = PrepareTestActorRuntime(config);

        ui32 hasUseFastPathCounter = 0;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->Recipient == MakeStorageStatsServiceId() &&
                    event->GetTypeRewrite() ==
                        TEvStatsService::EvVolumeSelfCounters)
                {
                    auto* msg =
                        event->Get<TEvStatsService::TEvVolumeSelfCounters>();

                    hasUseFastPathCounter =
                        msg->VolumeSelfCounters->Simple.UseFastPath.Value;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TVolumeClient volume(*runtime);

        int version = 0;

        auto updateConfig = [&](auto tags)
        {
            volume.UpdateVolumeConfig(
                0,       // maxBandwidth
                0,       // maxIops
                0,       // burstPercentage
                0,       // maxPostponedWeight
                false,   // throttlingEnabled
                ++version,
                NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                1024,       // block count per partition
                "vol0",     // diskId
                "cloud",    // cloudId
                "folder",   // folderId
                1,          // partition count
                0,          // blocksPerStripe
                tags);
            volume.WaitReady();
        };

        auto checkUseFastPath = [&](auto expectedVal)
        {
            volume.SendToPipe(
                std::make_unique<TEvVolumePrivate::TEvUpdateCounters>());
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(expectedVal, hasUseFastPathCounter);
        };

        updateConfig("");
        checkUseFastPath(0);

        updateConfig(TString(UseFastPathTagName));
        checkUseFastPath(1);
    }

    Y_UNIT_TEST(ShouldDisableByFlag)
    {
        NProto::TStorageServiceConfig config;
        config.SetDisableStartPartitionsForGc(true);
        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);

        bool externalBootHappened = false;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvWaitReadyResponse: {
                        externalBootHappened = true;
                        break;
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig();

        UNIT_ASSERT(externalBootHappened);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            false);

        // Flag StartPartitionsNeeded becomes true
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        // First reboot => partitions should start, but it's off by flag

        externalBootHappened = false;

        volume.RebootTablet();

        // Partitions had not to start in RebootTablet
        UNIT_ASSERT(!externalBootHappened);
    }

    Y_UNIT_TEST(ShouldWaitForAllGCReportsBeforeStopPartitions)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        bool gcReceived = false;
        bool partitionsStopped = false;
        bool externalBootHappened = false;

        bool StartPartitionsNeededSet = false;

        TAutoPtr<IEventHandle> evGarbageCollectorCompleted;
        ui64 oldTabletId = 0;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                if (!StartPartitionsNeededSet) {
                    return false;
                }
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvGarbageCollectorCompleted: {
                        auto* msg = event->Get<TEvPartition::TEvGarbageCollectorCompleted>();
                        if (!gcReceived) {
                            gcReceived = true;
                            evGarbageCollectorCompleted = event.Release();
                            return true;
                        }
                        oldTabletId = msg->TabletId;
                        break;
                    }
                    case TEvBootstrapper::EvStop: {
                        partitionsStopped = true;
                        break;
                    }
                    case TEvHiveProxy::EvBootExternalRequest: {
                        externalBootHappened = true;
                        break;
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig(
            // default arguments
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::EStorageMediaKind::STORAGE_MEDIA_HYBRID,
            1024,
            "vol0",
            "cloud",
            "folder",
            2 // partitions count
        );
        volume.RebootTablet();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            false);

        // Flag StartPartitionsNeeded becomes true
        volume.AddClient(clientInfo);
        volume.RemoveClient(clientInfo.GetClientId());

        StartPartitionsNeededSet = true;
        volume.RebootTablet();
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Partitions had to start in RebootTablet
        UNIT_ASSERT(externalBootHappened);
        // Partitions shouldn't be stopped, as not all partitions sent gc report
        UNIT_ASSERT(!partitionsStopped);

        runtime->Send(new IEventHandle(
            evGarbageCollectorCompleted->Recipient,
            evGarbageCollectorCompleted->Sender,
            new TEvPartition::TEvGarbageCollectorCompleted(oldTabletId)));

        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Not all partitions sent gc report => partitions shouldn't stop
        UNIT_ASSERT(!partitionsStopped);

        runtime->Send(evGarbageCollectorCompleted.Release());
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // All partitions sent gc report => partitions should stop
        UNIT_ASSERT(partitionsStopped);
    }

    Y_UNIT_TEST(ShouldGracefulyShutdownVolume)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);

        bool partitionsStopped = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    // Poison pill send to DR based partition actor.
                    case TEvents::TEvPoisonPill::EventType: {
                        partitionsStopped = true;
                        break;
                    }
                }
                return false;
            });

        volume.UpdateVolumeConfig(
            // default arguments
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024,
            "vol0",
            "cloud",
            "folder",
            1   // partitions count
        );
        volume.RebootTablet();

        volume.GracefulShutdown();
        UNIT_ASSERT(partitionsStopped);

        // Check that volume after TEvGracefulShutdownRequest
        // not in zombie state.
        volume.SendStatVolumeRequest();
        auto response = volume.RecvStatVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
    }

    Y_UNIT_TEST(ShouldReturnClientsAndHostnameInStatVolumeResponse)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();

        {
            NProto::TVolumeClientInfo info;
            info.SetClientId("c1");
            info.SetInstanceId("i1");
            info.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
            info.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);
            volume.AddClient(info);
        }

        {
            NProto::TVolumeClientInfo info;
            info.SetClientId("c2");
            info.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
            info.SetVolumeMountMode(NProto::VOLUME_MOUNT_REMOTE);
            volume.AddClient(info);
        }

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& clients = stat->Record.GetClients();
            UNIT_ASSERT_VALUES_EQUAL(2, clients.size());
            UNIT_ASSERT_VALUES_EQUAL("c1", clients[0].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL("i1", clients[0].GetInstanceId());
            UNIT_ASSERT_VALUES_EQUAL(0, clients[0].GetDisconnectTimestamp());
            UNIT_ASSERT_VALUES_EQUAL("c2", clients[1].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL("", clients[1].GetInstanceId());
            UNIT_ASSERT_VALUES_EQUAL(0, clients[1].GetDisconnectTimestamp());
            UNIT_ASSERT_VALUES_EQUAL(FQDNHostName(), stat->Record.GetTabletHost());
            UNIT_ASSERT_VALUES_EQUAL(2, stat->Record.GetVolumeGeneration());
        }

        auto now = runtime->GetCurrentTime();

        // rebooting to set DisconnectTimestamp and to increment VolumeGeneration
        volume.RebootTablet();

        {
            auto stat = volume.StatVolume();
            const auto& clients = stat->Record.GetClients();
            UNIT_ASSERT_VALUES_EQUAL(2, clients.size());
            UNIT_ASSERT_VALUES_EQUAL("c1", clients[0].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL("i1", clients[0].GetInstanceId());
            UNIT_ASSERT_C(
                clients[0].GetDisconnectTimestamp() > now.MicroSeconds(),
                TStringBuilder()
                    << "DisconnectTimestamp should be greater than reboot ts "
                    << clients[0].GetDisconnectTimestamp()
                    << ", " << now.MicroSeconds());
            UNIT_ASSERT_VALUES_EQUAL("c2", clients[1].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL("", clients[1].GetInstanceId());
            UNIT_ASSERT_C(
                clients[1].GetDisconnectTimestamp() > now.MicroSeconds(),
                TStringBuilder()
                    << "DisconnectTimestamp should be greater than reboot ts "
                    << clients[1].GetDisconnectTimestamp()
                    << ", " << now.MicroSeconds());
            UNIT_ASSERT_VALUES_EQUAL(FQDNHostName(), stat->Record.GetTabletHost());
            UNIT_ASSERT_VALUES_EQUAL(3, stat->Record.GetVolumeGeneration());
        }
    }

    Y_UNIT_TEST(ShouldReportTracesForNestedRequests)
    {
        NProto::TStorageServiceConfig storageServiceConfig;

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);

        bool gotVolumeActorId = false;
        TActorId volumeActor;
        TAutoPtr<IEventHandle> delayedRequest;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvBlockStore::EvUpdateVolumeConfigResponse: {
                        if (!gotVolumeActorId) {
                            volumeActor = ev->Sender;
                            gotVolumeActorId = true;
                        }
                        break;
                    }
                    case TEvService::EvWriteBlocksRequest: {
                        if (!gotVolumeActorId ||
                            ev->Sender != volumeActor)
                        {
                            break;
                        }
                        if (!delayedRequest) {
                            delayedRequest = ev.Release();
                            return true;
                        }
                    }
                }
                return false;
            }
        );

        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        {
            auto request = volume.CreateWriteBlocksRequest(
                TBlockRange64::WithLength(0, 1024),
                clientInfo.GetClientId(),
                1
            );
            request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

            volume.SendToPipe(std::move(request));
        }

        auto request = volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1
        );
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()->SetIsTraced(true);

        volume.SendToPipe(std::move(request));

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->Send(delayedRequest.Release());

        auto duplicateResponse = volume.RecvWriteBlocksResponse();
        auto response = volume.RecvWriteBlocksResponse();

        UNIT_ASSERT(HasProbe(
            duplicateResponse->Record.GetHeaders()
                .GetTrace()
                .GetLWTrace()
                .GetTrace(),
            "DuplicatedRequestReceived_Volume"));
    }

    Y_UNIT_TEST(ShouldReportOverlappingRequestsDetected)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetOverlappingRequestsPolicy(
            NProto::EOverlappingRequestsPolicy::ORP_ENABLE_WITH_CRIT_EVENT);

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);

        bool gotVolumeActorId = false;
        TActorId volumeActor;
        TAutoPtr<IEventHandle> delayedRequest;

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                switch (ev->GetTypeRewrite()) {
                    case TEvBlockStore::EvUpdateVolumeConfigResponse: {
                        if (!gotVolumeActorId) {
                            volumeActor = ev->Sender;
                            gotVolumeActorId = true;
                        }
                        break;
                    }
                    case TEvService::EvWriteBlocksRequest: {
                        if (!gotVolumeActorId || ev->Sender != volumeActor) {
                            break;
                        }
                        if (!delayedRequest) {
                            delayedRequest = ev.Release();
                            return true;
                        }
                    }
                }
                return false;
            });

        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto overlappingRequestsCounter = counters->GetCounter(
            "AppCriticalEvents/OverlappingRequestsDetected",
            true);

        // Send first request
        volume.SendToPipe(volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1));

        // Send overlapping request
        volume.SendToPipe(volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1));

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->Send(delayedRequest.Release());

        auto duplicateResponse = volume.RecvWriteBlocksResponse();
        auto response = volume.RecvWriteBlocksResponse();

        UNIT_ASSERT_VALUES_EQUAL(1, overlappingRequestsCounter->Val());
    }

    Y_UNIT_TEST(ShouldReportCrossPartitionRequestDetected)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetRequestSplitterPolicy(
            NProto::ERequestSplitterPolicy::RSP_ENABLE_WITH_CRIT_EVENT);

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));
        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::EStorageMediaKind::STORAGE_MEDIA_HDD,
            1024,
            "vol0",
            "cloud",
            "folder",
            2,
            1024);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto crossPartitionCounter = counters->GetCounter(
            "AppCriticalEvents/CrossPartitionRequestDetected",
            true);

        volume.WriteBlocks(
            TBlockRange64::WithLength(512, 1024),
            clientInfo.GetClientId(),
            1);

        UNIT_ASSERT_VALUES_EQUAL(1, crossPartitionCounter->Val());
    }

    Y_UNIT_TEST(ShouldNotReportCrossPartitionRequestDetectedForSinglePartition)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        storageServiceConfig.SetRequestSplitterPolicy(
            NProto::ERequestSplitterPolicy::RSP_ENABLE_WITH_CRIT_EVENT);

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));
        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::EStorageMediaKind::STORAGE_MEDIA_HDD,
            1024,
            "vol0",
            "cloud",
            "folder",
            2,
            1024);
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto crossPartitionCounter = counters->GetCounter(
            "AppCriticalEvents/CrossPartitionRequestDetected",
            true);

        volume.WriteBlocks(
            TBlockRange64::WithLength(0, 512),
            clientInfo.GetClientId(),
            1);

        UNIT_ASSERT_VALUES_EQUAL(0, crossPartitionCounter->Val());
    }

    Y_UNIT_TEST(ShouldDescribeFromBaseDisk)
    {
        NProto::TStorageServiceConfig storageServiceConfig;

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));
        runtime->RegisterService(
            MakeVolumeProxyServiceId(), runtime->AllocateEdgeActor(), 0);


        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,  // maxBandwidth
            0,  // maxIops
            0,  // burstPercentage
            0,  // maxPostponedWeight
            false,  // throttlingEnabled
            1,  // version
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024,   // block count per partition
            "vol0",  // diskId
            "cloud",  // cloudId
            "folder",  // folderId
            1,  // partition count
            2,  // blocksPerStripe
            "",  // tags
            "disk1",  // baseDiskId
            "ch"  // baseDiskCheckpointId
        );
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        bool firstWriteRequest = true;
        bool describeRequest = false;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvService::TEvWriteBlocksRequest::EventType:
                        if (firstWriteRequest) {
                            firstWriteRequest = false;
                            break;
                        }
                        runtime->Send(new IEventHandle(
                            event->Sender,
                            event->Sender,
                            new TEvService::TEvWriteBlocksResponse(
                                MakeError(E_REJECTED)),
                            0,
                            event->Cookie,
                            nullptr));
                        return TTestActorRuntime::EEventAction::DROP;
                    case TEvVolume::TEvDescribeBlocksRequest::EventType:
                        describeRequest = true;
                        runtime->Send(new IEventHandle(
                            event->Sender,
                            event->Sender,
                            new TEvVolume::TEvDescribeBlocksResponse(
                                MakeError(E_REJECTED))));
                        return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        auto writeRequest = volume.CreateWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1);

        volume.SendToPipe(std::move(writeRequest));
        auto response = volume.RecvWriteBlocksResponse();
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

        runtime->DispatchEvents({}, TDuration::Seconds(1));
        auto readRequest = volume.CreateReadBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId());
        volume.SendToPipe(std::move(readRequest));
        volume.RecvReadBlocksResponse();

        UNIT_ASSERT(describeRequest);
    }

    Y_UNIT_TEST(ShouldReturnErrorOnInvalidBlockRange)
    {
        auto runtime = PrepareTestActorRuntime();
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,                 // maxBandwidth
            0,                 // maxIops
            0,                 // burstPercentage
            0,                 // maxPostponedWeight
            false,             // throttlingEnabled
            1,                 // version
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            2048,              // block count per partition
            "vol0",            // diskId
            "cloud",           // cloudId
            "folder",          // folderId
            1,                 // partition count
            2,                 // blocksPerStripe
            "track-used",      // tags
            "base_disk",       // baseDiskId
            "checkpoint"       // baseDiskCheckpointId
        );
        volume.AddClient(clientInfo);
        volume.WaitReady();

        // WriteBlocks
        {
            auto request = volume.CreateWriteBlocksRequest(
                TBlockRange64::WithLength(1500, 1024),
                clientInfo.GetClientId(),
                1
            );
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvWriteBlocksResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
        }

        // Writing to a valid range that is covered by the range of the
        // previously rejected request should be successful.
        {
            auto response = volume.WriteBlocks(
                TBlockRange64::WithLength(1500, 500),
                clientInfo.GetClientId(),
                1);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // WriteBlocksLocal
        {
            TString data(DefaultBlockSize, 2);
            auto request = volume.CreateWriteBlocksLocalRequest(
                TBlockRange64::WithLength(1024 * 6, 1024),
                clientInfo.GetClientId(),
                data);
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
        }

        // ReadBlocks
        {
            auto request = volume.CreateReadBlocksRequest(
                TBlockRange64::WithLength(2048, 1024),
                clientInfo.GetClientId()
            );
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvReadBlocksResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
        }

        // ReadBlocksLocal
        {
            TGuardedSgList list;
            auto request = volume.CreateReadBlocksLocalRequest(
                TBlockRange64::WithLength(2048, 1024),
                list,
                clientInfo.GetClientId()
            );
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvReadBlocksLocalResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
        }

        // ZeroRequest
        {
            auto request = volume.CreateZeroBlocksRequest(
                TBlockRange64::WithLength(1024 * 10, 1048),
                clientInfo.GetClientId());
            volume.SendToPipe(std::move(request));
            auto response = volume.RecvZeroBlocksResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
        }
    }

    Y_UNIT_TEST(ShouldReportLongRunningForBaseDisk)
    {
        NProto::TStorageServiceConfig storageServiceConfig;

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));
        runtime->RegisterService(
            MakeVolumeProxyServiceId(), runtime->AllocateEdgeActor(), 0);

        // Enable Schedule for all actors!!!
        runtime->SetRegistrationObserverFunc(
            [](auto& runtime, const auto& parentId, const auto& actorId)
            {
                Y_UNUSED(parentId);
                runtime.EnableScheduleForActor(actorId);
            });

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,  // maxBandwidth
            0,  // maxIops
            0,  // burstPercentage
            0,  // maxPostponedWeight
            false,  // throttlingEnabled
            1,  // version
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024,   // block count per partition
            "vol0",  // diskId
            "cloud",  // cloudId
            "folder",  // folderId
            1,  // partition count
            2,  // blocksPerStripe
            "",  // tags
            "disk1",  // baseDiskId
            "ch"  // baseDiskCheckpointId
        );
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        auto makeDescribeResponse = []()
        {
            NKikimrProto::TLogoBlobID protoLogoBlobID1;
            protoLogoBlobID1.SetRawX1(142);
            protoLogoBlobID1.SetRawX2(143);
            protoLogoBlobID1.SetRawX3(0x8000);   // blob size 2028

            NKikimr::TLogoBlobID logoBlobID1(
                protoLogoBlobID1.GetRawX1(),
                protoLogoBlobID1.GetRawX2(),
                protoLogoBlobID1.GetRawX3());

            NProto::TRangeInBlob RangeInBlob1;
            RangeInBlob1.SetBlobOffset(0);
            RangeInBlob1.SetBlockIndex(0);
            RangeInBlob1.SetBlocksCount(1);

            NProto::TBlobPiece TBlobPiece1;
            TBlobPiece1.MutableBlobId()->CopyFrom(protoLogoBlobID1);
            TBlobPiece1.SetBSGroupId(2181038123);
            TBlobPiece1.MutableNotCompressedMarker();
            TBlobPiece1.MutableRanges()->Add(std::move(RangeInBlob1));

            auto result =
                std::make_unique<TEvVolume::TEvDescribeBlocksResponse>();
            result->Record.MutableBlobPieces()->Add(std::move(TBlobPiece1));
            return result;
        };
        // Make handler for stealing nested messages
        std::vector<std::unique_ptr<IEventHandle>> stolenRequests;
        auto requestThief = [&](TAutoPtr<IEventHandle>& event)
        {
            switch (event->GetTypeRewrite()) {
                case TEvVolume::TEvDescribeBlocksRequest::EventType:
                    runtime->Send(new IEventHandle(
                        event->Sender,
                        event->Sender,
                        makeDescribeResponse().release()
                        ));
                    return TTestActorRuntime::EEventAction::DROP;
                case TEvBlobStorage::EvGet: {
                    stolenRequests.push_back(
                        std::unique_ptr<IEventHandle>{event.Release()});
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        // Make handler for taking counters from TEvVolumeSelfCounters message.
        int longRunningReads = 0;
        TSimpleCounter writeCounter;
        auto takeCounters = [&](TAutoPtr<IEventHandle>& event)
        {
            if (event->Recipient == MakeStorageStatsServiceId() &&
                event->GetTypeRewrite() ==
                    TEvStatsService::EvVolumeSelfCounters)
            {
                auto* msg =
                    event->Get<TEvStatsService::TEvVolumeSelfCounters>();
                longRunningReads +=
                    msg->VolumeSelfCounters->Simple.LongRunningReadBlob.Value;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        // Ready to postpone request.
        runtime->SetObserverFunc(requestThief);

        // Starting the execution of the request. It won't be finished since we
        // stole it EvGet message.
        auto readRequest = volume.CreateReadBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId());
        volume.SendToPipe(std::move(readRequest));

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvBlobStorage::EvGet);
        runtime->DispatchEvents(options, TDuration());
        UNIT_ASSERT_VALUES_UNEQUAL(0, stolenRequests.size());

        // Wait for EvLongRunningOperation arrived.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionCommonPrivate::EvLongRunningOperation);
            runtime->AdvanceCurrentTime(TDuration::Seconds(60));
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        // Wait for EvDiskRegistryBasedPartitionCounters arrived.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvVolume::TEvDiskRegistryBasedPartitionCounters::EventType);
            runtime->DispatchEvents(options);
        }

        // Wait for counters.
        {
            runtime->SetObserverFunc(takeCounters);
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvVolumePrivate::TEvPartStatsSaved::EventType);
            runtime->DispatchEvents(options);

            UNIT_ASSERT_VALUES_EQUAL(1, longRunningReads);
        }
    }

    Y_UNIT_TEST(ShouldStartPartitionsAfterStop)
    {
        NProto::TStorageServiceConfig storageServiceConfig;

        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        THashMap<TString, NProto::TUpdateVolumeParamsMapValue> volumeParams;

        bool externalBootHappened = false;

        TAutoPtr<IEventHandle> handle;

        TActorId stoppedBootstrapperActorId;
        TActorId restoredBootstrapperActorId;

        ui32 generation;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBootstrapper::EvStop: {
                        stoppedBootstrapperActorId = event->Recipient;
                        handle = event.Release();
                        return true;
                    }
                    case TEvHiveProxy::EvBootExternalRequest: {
                        restoredBootstrapperActorId = event->Recipient;
                        externalBootHappened = true;
                        return false;
                    }
                    case TEvTablet::EvRestored: {
                        auto* msg = event->Get<TEvTablet::TEvRestored>();
                        generation = msg->Generation;
                        return false;
                    }
                }
                return false;
            }
        );

        externalBootHappened = false;

        volume.UpdateVolumeParams("vol0", volumeParams);

        // Partitions should be started even if stopping haven't finished
        UNIT_ASSERT(externalBootHappened);
        UNIT_ASSERT(handle);
        // Generation should be increased
        UNIT_ASSERT_EQUAL(generation, 2);

        runtime->Send(handle.Release());
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Check that restored bootstrapper is new
        UNIT_ASSERT(stoppedBootstrapperActorId != restoredBootstrapperActorId);
    }

    Y_UNIT_TEST(ShouldResetAllPipesUponUpdateConfig)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            1);

        auto clientId = clientInfo1.GetClientId();

        volume.AddClient(clientInfo1);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            2);
        volume.ReconnectPipe();

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0,
            1);

        clientInfo2.SetClientId(clientId);

        volume.AddClient(clientInfo2);

        volume.RemoveClient(clientId);

        auto stat = volume.StatVolume();
        const auto& clients = stat->Record.GetClients();
        UNIT_ASSERT_VALUES_EQUAL(clients.size(), 0);
    }

    Y_UNIT_TEST(ShouldShareDirectWriteBandwidthQuotaBetweenMirroredPartitions)
    {
        NProto::TStorageServiceConfig config;
        config.SetMultiAgentWriteEnabled(true);
        config.SetDirectWriteBandwidthQuota(8_KB);

        auto diskRegistryState = MakeIntrusive<TDiskRegistryState>();
        diskRegistryState->ReplicaCount = 2;
        TVector<NProto::TDeviceConfig> devices;
        devices.push_back(MakeDevice("uuid0", "dev0", "transport0"));
        devices.push_back(MakeDevice("uuid1", "dev1", "transport1"));
        devices.push_back(MakeDevice("uuid2", "dev2", "transport2"));
        devices.push_back(MakeDevice("uuid3", "dev3", "transport3"));
        devices.push_back(MakeDevice("uuid4", "dev4", "transport4"));
        devices.push_back(MakeDevice("uuid5", "dev5", "transport5"));
        diskRegistryState->Devices = std::move(devices);

        auto runtime = PrepareTestActorRuntime(config, diskRegistryState);

        TVolumeClient volume1(*runtime, 0, TestVolumeTablets[0]);
        volume1.CreateVolume(volume1.CreateUpdateVolumeConfigRequest(
            0,
            0,
            0,
            0,
            false,
            1,
            NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024,   // block count per partition
            "vol1"));
        volume1.WaitReady();

        auto clientInfo1 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume1.AddClient(clientInfo1);

        TVolumeClient volume2(*runtime, 0, TestVolumeTablets[1]);
        volume2.CreateVolume(volume2.CreateUpdateVolumeConfigRequest(
            0,
            0,
            0,
            0,
            false,
            1,
            NProto::STORAGE_MEDIA_SSD_MIRROR3,
            1024,   // block count per partition
            "vol2"));
        volume2.WaitReady();

        auto clientInfo2 = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume2.AddClient(clientInfo2);

        ui32 writeRequests = 0;
        ui32 multiAgentWriteRequests = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->Recipient == MakeStorageStatsServiceId() &&
                    event->GetTypeRewrite() ==
                        TEvStatsService::EvVolumePartCounters)
                {
                    auto* msg =
                        event->Get<TEvStatsService::TEvVolumePartCounters>();

                    const auto& counters = msg->DiskCounters->RequestCounters;
                    multiAgentWriteRequests +=
                        counters.WriteBlocksMultiAgent.Count;
                    writeRequests += counters.WriteBlocks.Count;

                    // Every volume should do both multi-agent and ordinary
                    // writes.
                    UNIT_ASSERT_VALUES_EQUAL(
                        counters.WriteBlocksMultiAgent.Count,
                        counters.WriteBlocks.Count / 3);
                }

                return false;
            });

        for (int i = 0; i < 2; ++i) {
            volume1.WriteBlocks(
                TBlockRange64::MakeOneBlock(i),
                clientInfo1.GetClientId(),
                i);
            volume2.WriteBlocks(
                TBlockRange64::MakeOneBlock(i),
                clientInfo2.GetClientId(),
                i);
        }

        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        runtime->AdvanceCurrentTime(UpdateCountersInterval);
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(6, writeRequests);
        UNIT_ASSERT_VALUES_EQUAL(2, multiAgentWriteRequests);
    }

    Y_UNIT_TEST(ShouldAggregateMetricsFromTabletsAndSendThemToHive)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        runtime->AdvanceCurrentTime(TDuration::Seconds(15));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(100));

        NKikimrTabletBase::TMetrics metrics;
        NKikimrTabletBase::TMetrics partitionMetrics;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case NKikimr::TEvLocal::EvTabletMetrics: {
                        const auto* msg =
                            event->Get<NKikimr::TEvLocal::TEvTabletMetrics>();
                        if (TestTabletId == msg->TabletId) {
                            const auto* msg = event->Get<
                                NKikimr::TEvLocal::TEvTabletMetrics>();
                            metrics = msg->ResourceValues;
                        }
                        break;
                    }
                    case TEvStatsService::EvVolumePartCounters: {
                        auto* msg =
                            event
                                ->Get<TEvStatsService::TEvVolumePartCounters>();
                        msg->TabletMetrics = partitionMetrics;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // advance time to make previous metrics obsolete
        runtime->AdvanceCurrentTime(TDuration::Seconds(120));

        // initial sample
        {
            partitionMetrics = NKikimrTabletBase::TMetrics();
            partitionMetrics.SetCPU(60000000);
            partitionMetrics.SetNetwork(60000000);
            partitionMetrics.SetStorage(60000000);

            {
                auto& readBw = *partitionMetrics.AddGroupReadThroughput();
                readBw.SetChannel(1);
                readBw.SetGroupID(2);
                readBw.SetThroughput(1 << 20);
            }

            {
                auto& writeBw = *partitionMetrics.AddGroupWriteThroughput();
                writeBw.SetChannel(1);
                writeBw.SetGroupID(2);
                writeBw.SetThroughput(1 << 20);
            }

            runtime->AdvanceCurrentTime(TDuration::Seconds(15));
            {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvStatsService::EvVolumePartCounters);
                runtime->DispatchEvents(options);
            }
        }

        runtime->AdvanceCurrentTime(TDuration::Seconds(120));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NKikimr::TEvLocal::EvTabletMetrics);
            runtime->DispatchEvents(options);
        }

        // sample to check
        {
            partitionMetrics = NKikimrTabletBase::TMetrics();
            partitionMetrics.SetCPU(60000000);
            partitionMetrics.SetNetwork(60000000);
            partitionMetrics.SetStorage(60000000);

            {
                auto& readBw = *partitionMetrics.AddGroupReadThroughput();
                readBw.SetChannel(1);
                readBw.SetGroupID(2);
                readBw.SetThroughput(1 << 20); // significant change
            }

            {
                auto& writeBw = *partitionMetrics.AddGroupWriteThroughput();
                writeBw.SetChannel(1);
                writeBw.SetGroupID(2);
                writeBw.SetThroughput(1 << 20); // significant change
            }

            runtime->AdvanceCurrentTime(TDuration::Seconds(15));
            {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvStatsService::EvVolumePartCounters);
                runtime->DispatchEvents(options);
            }
        }

        UNIT_ASSERT_VALUES_UNEQUAL(0, metrics.GetCPU());
        UNIT_ASSERT_VALUES_UNEQUAL(0, metrics.GetNetwork());
        UNIT_ASSERT_VALUES_UNEQUAL(0, metrics.GetStorage());

        UNIT_ASSERT_VALUES_EQUAL(1, metrics.GroupReadThroughputSize());
        const auto& readBw = metrics.GetGroupReadThroughput(0);
        UNIT_ASSERT_VALUES_EQUAL(1, readBw.GetChannel());
        UNIT_ASSERT_VALUES_EQUAL(2, readBw.GetGroupID());
        UNIT_ASSERT_VALUES_UNEQUAL(0, readBw.GetThroughput());

        UNIT_ASSERT_VALUES_EQUAL(1, metrics.GroupWriteThroughputSize());
        const auto& writeBw = metrics.GetGroupWriteThroughput(0);
        UNIT_ASSERT_VALUES_EQUAL(1, writeBw.GetChannel());
        UNIT_ASSERT_VALUES_EQUAL(2, writeBw.GetGroupID());
        UNIT_ASSERT_VALUES_UNEQUAL(0, writeBw.GetThroughput());
    }

    Y_UNIT_TEST(PartitionShouldReportToVolumeAverageBandwidth)
    {
        NProto::TStorageServiceConfig storageServiceConfig;
        auto runtime = PrepareTestActorRuntime(std::move(storageServiceConfig));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        const auto range = TBlockRange64::WithLength(0, 1024);
        volume.WriteBlocks(range, clientInfo.GetClientId(), 'A');
        for (int i = 0; i < 14; i++) {
            volume.ReadBlocks(range, clientInfo.GetClientId());
        }
        runtime->AdvanceCurrentTime(TDuration::Seconds(15));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
        volume.ReadBlocks(range, clientInfo.GetClientId());

        NKikimrTabletBase::TMetrics partitionMetrics;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvStatsService::EvVolumePartCounters: {
                        auto* msg =
                            event
                                ->Get<TEvStatsService::TEvVolumePartCounters>();
                        if (msg->TabletMetrics.HasNetwork() &&
                            msg->TabletMetrics.HasCPU())
                        {
                            partitionMetrics = msg->TabletMetrics;
                        }
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // Wait for statistics.
        runtime->AdvanceCurrentTime(TDuration::Seconds(15));
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]()
            {
                return partitionMetrics.GetNetwork() > 0;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        UNIT_ASSERT_VALUES_UNEQUAL(0, partitionMetrics.GetCPU());
        // The actual value should be slightly less than 4MiB/s, since we are
        // averaging over a little more than 15 seconds.
        UNIT_ASSERT_GE(4_MB, partitionMetrics.GetNetwork());
        UNIT_ASSERT_LT(3_MB, partitionMetrics.GetNetwork());

        // Advance another 30 seconds. In total since the first read is over 60
        // now.
        runtime->AdvanceCurrentTime(TDuration::Seconds(30));
        volume.ReadBlocks(range, clientInfo.GetClientId());

        // Wait for statistics.
        runtime->AdvanceCurrentTime(TDuration::Seconds(15));
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]()
            {
                return !partitionMetrics.GetGroupReadThroughput().empty();
            };
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }
        UNIT_ASSERT_VALUES_UNEQUAL(0, partitionMetrics.GetCPU());
        UNIT_ASSERT_VALUES_UNEQUAL(0, partitionMetrics.GetNetwork());
        // Each 60 seconds groups throughput should be updated.
        UNIT_ASSERT(!partitionMetrics.GetGroupReadThroughput().empty());
        UNIT_ASSERT_VALUES_UNEQUAL(
            0,
            partitionMetrics.GetGroupReadThroughput()[0].GetThroughput());
    }

    Y_UNIT_TEST(ShouldSetAllZeroesFlag)
    {
        NProto::TStorageServiceConfig config;
        config.SetOptimizeVoidBuffersTransferForReadsEnabled(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);
        const auto blocks =
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize;
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blocks);

        volume.WaitReady();

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            2,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            blocks);

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        // Let's write something in the block with index 0.
        volume.WriteBlocks(
            TBlockRange64::MakeOneBlock(0),
            clientInfo.GetClientId(),
            1);

        const TBlockRange64 ranges[] = {
            TBlockRange64::MakeOneBlock(0),
            TBlockRange64::MakeOneBlock(1),
            TBlockRange64::WithLength(0, 10),
            TBlockRange64::WithLength(1, 10),
        };

        // Check that the AllZeros flag is set correctly for ReadBlock requests.
        for (auto range: ranges) {
            auto resp = volume.ReadBlocks(
                range,
                clientInfo.GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(
                !range.Contains(0),
                resp->Record.GetAllZeroes());
        }

        // Check that the AllZeros flag is set correctly for ReadBlockLocal
        // requests.
        for (auto range: ranges) {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize));
            auto resp = volume.ReadBlocksLocal(
                range,
                TGuardedSgList(std::move(sglist)),
                clientInfo.GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(
                !range.Contains(0),
                resp->Record.GetAllZeroes());
        }
    }

    // Verify that live host ICB stays above a volume StorageConfig patch
    // through replacement and tablet reboot, and that Restore exposes raw
    // patch/global values.
    Y_UNIT_TEST(ShouldKeepLiveIcbAfterStorageConfigPatch)
    {
        // Start with distinct global values and check ICB before any patch.
        NProto::TStorageServiceConfig config;
        config.SetMaxMigrationIoDepth(4);
        config.SetMaxMigrationBandwidth(100);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();
        auto& board = *runtime->GetAppData().Icb;
        TAtomic previousValue = {};
        board.SetValue("BlockStore_MaxMigrationIoDepth", 8, previousValue);
        UNIT_ASSERT_VALUES_EQUAL(
            8,
            volume.GetStorageConfig()
                ->Record.GetStorageConfig()
                .GetMaxMigrationIoDepth());

        // Keep the operator value above a newly persisted volume patch.
        NProto::TStorageServiceConfig patch;
        patch.SetMaxMigrationIoDepth(1);
        volume.ChangeStorageConfig(patch);
        UNIT_ASSERT_VALUES_EQUAL(
            8,
            volume.GetStorageConfig()
                ->Record.GetStorageConfig()
                .GetMaxMigrationIoDepth());
        board.SetValue("BlockStore_MaxMigrationIoDepth", 16, previousValue);
        UNIT_ASSERT_VALUES_EQUAL(
            16,
            volume.GetStorageConfig()
                ->Record.GetStorageConfig()
                .GetMaxMigrationIoDepth());

        // Reload the persisted patch while both controls have overrides.
        board.SetValue("BlockStore_MaxMigrationBandwidth", 400, previousValue);
        volume.RebootTablet();
        volume.WaitReady();
        auto response = volume.GetStorageConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            16,
            response->Record.GetStorageConfig().GetMaxMigrationIoDepth());
        UNIT_ASSERT_VALUES_EQUAL(
            400,
            response->Record.GetStorageConfig().GetMaxMigrationBandwidth());

        // Observe a later ICB write after loading the patch from the database.
        board.SetValue("BlockStore_MaxMigrationIoDepth", 32, previousValue);
        UNIT_ASSERT_VALUES_EQUAL(
            32,
            volume.GetStorageConfig()
                ->Record.GetStorageConfig()
                .GetMaxMigrationIoDepth());

        // Restore the patched field and the unpatched field to their raw bases.
        board.RestoreDefault("BlockStore_MaxMigrationIoDepth");
        board.RestoreDefault("BlockStore_MaxMigrationBandwidth");
        response = volume.GetStorageConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response->Record.GetStorageConfig().GetMaxMigrationIoDepth());
        UNIT_ASSERT_VALUES_EQUAL(
            100,
            response->Record.GetStorageConfig().GetMaxMigrationBandwidth());

        // Replace the persisted patch and retain the same live ICB connection.
        patch.SetMaxMigrationIoDepth(2);
        volume.ChangeStorageConfig(patch);
        board.SetValue("BlockStore_MaxMigrationIoDepth", 64, previousValue);
        UNIT_ASSERT_VALUES_EQUAL(
            64,
            volume.GetStorageConfig()
                ->Record.GetStorageConfig()
                .GetMaxMigrationIoDepth());
        board.RestoreDefault("BlockStore_MaxMigrationIoDepth");
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            volume.GetStorageConfig()
                ->Record.GetStorageConfig()
                .GetMaxMigrationIoDepth());
    }

    Y_UNIT_TEST(ShouldGetStorageConfig)
    {
        NProto::TStorageServiceConfig config;
        config.SetCompactionRangeCountPerRun(10);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        NProto::TStorageServiceConfig patch;
        patch.SetCompactionRangeCountPerRun(11);
        volume.ChangeStorageConfig(std::move(patch));

        auto response = volume.GetStorageConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            11,
            response->Record.GetStorageConfig().GetCompactionRangeCountPerRun());
    }

    void DoShouldRejectRequestsWhenVolumeIsKilled(
        bool multipartition,
        bool trackUsed)
    {
        auto runtime = PrepareTestActorRuntime({});
        const ui32 partitionCount = multipartition ? 2 : 1;

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_HYBRID,
            7 * 1024,   // block count per partition
            "vol0",
            "cloud",
            "folder",
            partitionCount,                 // partition count
            2,                              // blocksPerStripe
            trackUsed ? "track-used" : ""   // tags
        );
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        // Make the interceptor for WriteBlocks responses from the partition.
        ui32 droppedResponseCount = 0;
        auto dropPartitionResponses =
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() == TEvService::EvWriteBlocksResponse) {
                ++droppedResponseCount;
                return true;
            }

            return false;
        };
        auto oldFilter = runtime->SetEventFilter(dropPartitionResponses);

        // Send write request.
        volume.SendWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1024),
            clientInfo.GetClientId(),
            1);

        // Waiting for the interception of all responses from the partitions.
        TDispatchOptions options;
        options.CustomFinalCondition = [&]()
        {
            return droppedResponseCount == partitionCount;
        };
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        // Remove the responses interceptor.
        runtime->SetEventFilter(oldFilter);

        // Restarting the volume tablet. It must respond to requests that have
        // not yet been completed.
        volume.RebootTablet();

        // Check response.
        auto response = volume.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            "Shutting down",
            response->GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldRejectRequestsWhenSinglePartitionVolumesIsKilled)
    {
        DoShouldRejectRequestsWhenVolumeIsKilled(false, false);
    }

    Y_UNIT_TEST(ShouldRejectRequestsWhenMultiPartitionVolumesIsKilled)
    {
        DoShouldRejectRequestsWhenVolumeIsKilled(true, false);
    }

    Y_UNIT_TEST(ShouldRejectRequestsWhenTrackUsedAndSinglePartitionVolumesIsKilled)
    {
        DoShouldRejectRequestsWhenVolumeIsKilled(false, true);
    }

    Y_UNIT_TEST(ShouldRejectRequestsWhenTrackUsedAndMultiPartitionVolumesIsKilled)
    {
        DoShouldRejectRequestsWhenVolumeIsKilled(true, true);
    }

    void DoShouldRejectDuplicateWriteBlocksLocalWhenVolumeIsKilled(bool rebootSysTablet)
    {
        NProto::TStorageServiceConfig config;
        config.SetOverlappingRequestsPolicy(NProto::EOverlappingRequestsPolicy::ORP_ENABLE);

        auto runtime = PrepareTestActorRuntime(config);

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        const auto range = TBlockRange64::WithLength(0, 1024);
        const TString originalBlockContent = GetBlockContent(1);
        const TString duplicateBlockContent = GetBlockContent(2);

        ui32 droppedResponseCount = 0;

        auto dropPartitionResponses =
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() == TEvService::EvWriteBlocksLocalResponse) {
                ++droppedResponseCount;
                return true;
            }

            return false;
        };

        auto oldFilter = runtime->SetEventFilter(dropPartitionResponses);
        volume.SendWriteBlocksLocalRequest(
            range,
            clientInfo.GetClientId(),
            originalBlockContent);

        TDispatchOptions options;
        options.CustomFinalCondition = [&]()
        {
            return droppedResponseCount == 1;
        };

        runtime->DispatchEvents(options, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(1, droppedResponseCount);

        runtime->SetEventFilter(oldFilter);

        constexpr ui32 DuplicateCount = 3;

        for (ui32 i = 0; i < DuplicateCount; ++i) {
            volume.SendWriteBlocksLocalRequest(
                range,
                clientInfo.GetClientId(),
                duplicateBlockContent);
        }

        runtime->DispatchEvents({}, TDuration::Seconds(1));

        if (rebootSysTablet) {
            volume.RebootSysTablet();
        } else {
            volume.RebootTablet();
        }

        for (ui32 i = 0; i < DuplicateCount + 1; ++i) {
            auto response = volume.RecvWriteBlocksLocalResponse(TDuration::Seconds(1));

            UNIT_ASSERT_C(response, "Request did not receive a response");
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }
    }

    Y_UNIT_TEST(ShouldRejectDuplicateWriteBlocksLocalWhenVolumeUserActorIsKilled)
    {
        DoShouldRejectDuplicateWriteBlocksLocalWhenVolumeIsKilled(false);
    }

    Y_UNIT_TEST(ShouldRejectDuplicateWriteBlocksLocalWhenVolumeSysActorIsKilled)
    {
        DoShouldRejectDuplicateWriteBlocksLocalWhenVolumeIsKilled(true);
    }

    Y_UNIT_TEST(ShouldHandleAllocationErrorsWhenUpdatingConfig)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetMaxMigrationBandwidth(999'999'999);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            32768    // block count
        );

        volume.WaitReady();

        {
            auto stat = volume.StatVolume();
            const auto& devices = stat->Record.GetVolume().GetDevices();
            const auto& replicas = stat->Record.GetVolume().GetReplicas();
            UNIT_ASSERT_VALUES_EQUAL(1, devices.size());
            UNIT_ASSERT_VALUES_EQUAL("transport0", devices[0].GetTransportId());

            UNIT_ASSERT_VALUES_EQUAL(2, replicas.size());
            UNIT_ASSERT_VALUES_EQUAL(1, replicas[0].DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport1",
                replicas[0].GetDevices(0).GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(1, replicas[1].DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2",
                replicas[1].GetDevices(0).GetTransportId());
        }

        int count = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() ==
                        TEvDiskRegistry::EvAllocateDiskRequest &&
                    count < 5)
                {
                    ++count;

                    runtime->Send(new IEventHandle(
                        ev->Sender,
                        ev->Sender,
                        new TEvDiskRegistry::TEvAllocateDiskResponse(
                            MakeError(E_REJECTED, "Test #" + ToString(count))),
                        0,
                        ev->Cookie));

                    return true;
                }

                return false;
            });

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            2,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            32768    // block count
        );

        UNIT_ASSERT_VALUES_EQUAL(1, count);

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        {
            auto response = volume.AddClient(clientInfo);
            const auto& v = response->Record.GetVolume();
            UNIT_ASSERT_VALUES_EQUAL(1, v.DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport0",
                v.GetDevices(0).GetTransportId()
            );

            UNIT_ASSERT_VALUES_EQUAL(2, v.ReplicasSize());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(0).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport1",
                v.GetReplicas(0).GetDevices(0).GetTransportId());
            UNIT_ASSERT_VALUES_EQUAL(1, v.GetReplicas(1).DevicesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "transport2",
                v.GetReplicas(1).GetDevices(0).GetTransportId());
        }
    }

    TVector<TString> WriteToDiskWithInflightDataCorruptionAndReadResults(
        NCloud::NProto::EStorageMediaKind mediaKind,
        ui32 writeNumberToIntercept,
        const TString& tags,
        bool disableUsingIntermediateWriteBuffer = false)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetDisableUsingIntermediateWriteBuffer(
            disableUsingIntermediateWriteBuffer);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        state->ReplicaCount = 2;

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            mediaKind,
            1024,
            "vol0",
            "cloud",
            "folder",
            1, // partition count
            0, // blocksPerStripe
            tags);

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        // intercepting write request to one of the replicas
        TAutoPtr<IEventHandle> writeToReplica;
        ui32 writeNo = 0;
        auto obs = [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite()
                    == TEvService::EvWriteBlocksLocalRequest)
            {
                ++writeNo;
                if (writeNo == writeNumberToIntercept) {
                    writeToReplica = event.Release();
                    return true;
                }
            }

            return false;
        };

        runtime->SetEventFilter(obs);

        const auto range = TBlockRange64::WithLength(0, 1);
        const TString adata(4_KB, 'a');
        const TString bdata(4_KB, 'b');
        TString blockData;
        // using explicit memcpy to avoid COW
        blockData.ReserveAndResize(adata.size());
        memcpy(blockData.begin(), adata.c_str(), adata.size());

        // sending write request to the volume - the request should hang
        {
            volume.SendWriteBlocksLocalRequest(
                range,
                clientInfo.GetClientId(),
                blockData);

            runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
            UNIT_ASSERT(writeToReplica);
            TEST_NO_RESPONSE(runtime, WriteBlocksLocal);

        }

        // replacing block data
        memcpy(blockData.begin(), bdata.c_str(), bdata.size());

        // releasing the intercepted request
        runtime->Send(writeToReplica.Release());
        runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
        {
            auto response = volume.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        // the data in all replicas should be the same and should be equal to
        // the version before the replacement
        TVector<TString> results;
        for (ui32 i = 0; i < 3; ++i) {
            auto response = volume.ReadBlocks(range, clientInfo.GetClientId());
            const auto& bufs = response->Record.GetBlocks().GetBuffers();
            UNIT_ASSERT_VALUES_EQUAL(1, bufs.size());
            results.push_back(bufs[0]);
        }

        volume.RemoveClient(clientInfo.GetClientId());

        return results;
    }

    Y_UNIT_TEST(ShouldCopyWriteRequestDataBeforeWritingToStorageIfTagIsSetM3)
    {
        auto results = WriteToDiskWithInflightDataCorruptionAndReadResults(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            // 1 - to volume
            // 1 - to mirror actor
            // 3 - to 3 replicas
            1 + 1 + 3,
            "use-intermediate-write-buffer");
        const TString adata(4_KB, 'a');
        UNIT_ASSERT_VALUES_EQUAL(adata, results[0]);
        UNIT_ASSERT_VALUES_EQUAL(adata, results[1]);
        UNIT_ASSERT_VALUES_EQUAL(adata, results[2]);
    }

    Y_UNIT_TEST(
        ShouldNotCopyWriteRequestDataBeforeWritingToStorageIfTagIsSetM3ButFeatureIsDisabled)
    {
        auto results = WriteToDiskWithInflightDataCorruptionAndReadResults(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            // 1 - to volume
            // 1 - to mirror actor
            // 3 - to 3 replicas
            1 + 1 + 3,
            "use-intermediate-write-buffer",
            /*disableUsingIntermediateWriteBuffer=*/true);
        const TString adata(4_KB, 'a');

        const bool replica1Match = (adata == results[0]);
        const bool replica2Match = (adata == results[1]);
        const bool replica3Match = (adata == results[2]);
        // One of the replicas should have inconsistent data due to disabled
        // feature.
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            replica1Match + replica2Match + replica3Match);
    }

    Y_UNIT_TEST(ShouldHaveDifferentDataInReplicasUponInflightBufferCorruptionM3)
    {
        auto results = WriteToDiskWithInflightDataCorruptionAndReadResults(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3,
            // 1 - to volume
            // 1 - to mirror actor
            // 3 - to 3 replicas (nonrepl part actors)
            1 + 1 + 3,
            "");
        const TString adata(4_KB, 'a');
        const TString bdata(4_KB, 'b');
        UNIT_ASSERT_VALUES_EQUAL(adata, results[0]);
        UNIT_ASSERT_VALUES_EQUAL(adata, results[1]);
        UNIT_ASSERT_VALUES_EQUAL(bdata, results[2]);
    }

    Y_UNIT_TEST(ShouldCopyWriteRequestDataBeforeWritingToStorageIfTagIsSetNonrepl)
    {
        auto results = WriteToDiskWithInflightDataCorruptionAndReadResults(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            // 1 - to volume
            // 1 - to nonrepl part actor
            1 + 1,
            "use-intermediate-write-buffer");
        const TString adata(4_KB, 'a');
        UNIT_ASSERT_VALUES_EQUAL(adata, results[0]);
        UNIT_ASSERT_VALUES_EQUAL(adata, results[1]);
        UNIT_ASSERT_VALUES_EQUAL(adata, results[2]);
    }

    Y_UNIT_TEST(ShouldHaveChangedDataInStorageUponInflightBufferCorruptionNonrepl)
    {
        auto results = WriteToDiskWithInflightDataCorruptionAndReadResults(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            // 1 - to volume
            // 1 - to nonrepl part actor
            1 + 1,
            "");
        const TString bdata(4_KB, 'b');
        UNIT_ASSERT_VALUES_EQUAL(bdata, results[0]);
        UNIT_ASSERT_VALUES_EQUAL(bdata, results[1]);
        UNIT_ASSERT_VALUES_EQUAL(bdata, results[2]);
    }

    Y_UNIT_TEST(ShouldNotPerformIoWithPredefinedWhenOtherClient)
    {
        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        auto state = MakeIntrusive<TDiskRegistryState>();
        auto runtime = PrepareTestActorRuntime(config, state);

        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            1024,
            "vol0",
            "cloud",
            "folder",
            1,                           // partition count
            0,                           // blocksPerStripe
            "source-disk-id=vol0-copy"   // tags
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);
        volume.WaitReady();

        // IO with predefined CopyVolumeClientId declined when other session
        // exists.
        {
            volume.SendWriteBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                TString(CopyVolumeClientId),
                1);
            auto response = volume.RecvWriteBlocksResponse(TDuration::Zero());
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_BS_INVALID_SESSION,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
        {
            volume.SendZeroBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                TString(CopyVolumeClientId));
            auto response = volume.RecvZeroBlocksResponse(TDuration::Zero());
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_BS_INVALID_SESSION,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
        {
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                TString(CopyVolumeClientId));
            auto response = volume.RecvReadBlocksResponse(TDuration::Zero());
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    Y_UNIT_TEST(ShouldForwardReadBlocksLocalRequestToMultipartitionVolume)
    {
        auto runtime = PrepareTestActorRuntime();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig(
            0,       // maxBandwidth
            0,       // maxIops
            0,       // burstPercentage
            0,       // maxPostponedWeight
            false,   // throttlingEnabled
            1,       // version
            NCloud::NProto::EStorageMediaKind::STORAGE_MEDIA_HDD,
            2048,       // block count per partition
            "vol0",     // diskId
            "cloud",    // cloudId
            "folder",   // folderId
            2,          // partitions count
            2           // blocksPerStripe
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);
        volume.WaitReady();

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvReadBlobRequest: {
                        auto response = std::make_unique<
                            TEvPartitionCommonPrivate::TEvReadBlobResponse>(
                            MakeError(E_IO, "Simulated blob read failure"));

                        runtime->Send(
                            new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                response.release(),
                                0,   // flags
                                event->Cookie),
                            0);

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        volume.WriteBlocks(
            TBlockRange64::WithLength(0, 3500),
            clientInfo.GetClientId(),
            1);

        // ReadBlocksLocal
        {
            TGuardedBuffer<TString> Buffer =
                TGuardedBuffer(TString::Uninitialized(1024 * DefaultBlockSize));
            auto sgList = Buffer.GetGuardedSgList();
            auto sgListOrError =
                SgListNormalize(sgList.Acquire().Get(), DefaultBlockSize);

            UNIT_ASSERT(!HasError(sgListOrError));
            TGuardedSgList guardedSglist(
                TSgList(std::move(sgListOrError.ExtractResult())));

            auto request = volume.CreateReadBlocksLocalRequest(
                TBlockRange64::WithLength(2000, 1024),
                guardedSglist,
                clientInfo.GetClientId());
            request->Record.ShouldReportFailedRangesOnFailure = true;

            volume.SendToPipe(std::move(request));
            auto response = volume.RecvReadBlocksLocalResponse();
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_IO,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                response->Record.FailInfo.FailedRanges.size());
        }
    }

    // ====== checkrange tests
    // --- base TestCase
    Y_UNIT_TEST(ShouldCommonCheckRangeSSDNonreplicated)
    {
        DoTestShouldCommonCheckRange(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldCommonCheckRangeMirror2)
    {
        DoTestShouldCommonCheckRange(NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2);
    }

    Y_UNIT_TEST(ShouldCommonCheckRangeMirror3)
    {
        DoTestShouldCommonCheckRange(NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3);
    }

    Y_UNIT_TEST(ShouldCommonCheckRangeSSD)
    {
        DoTestShouldCommonCheckRange(NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldCommonCheckRangeHDD)
    {
        DoTestShouldCommonCheckRange(NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldCommonCheckRangeHybrid)
    {
        DoTestShouldCommonCheckRange(NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    //--- empty disk (with no written data)
    Y_UNIT_TEST(ShouldSuccessfullyCheckRangeIfDiskIsEmptySSDNonreplicated)
    {
        DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldSuccessfullyCheckRangeIfDiskIsEmptyMirror2)
    {
        DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2);
    }

    Y_UNIT_TEST(ShouldSuccessfullyCheckRangeIfDiskIsEmptyMirror3)
    {
        DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3);
    }

    Y_UNIT_TEST(ShouldSuccessfullyCheckRangeIfDiskIsEmptySSD)
    {
        DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldSuccessfullyCheckRangeIfDiskIsEmptyHDD)
    {
        DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldSuccessfullyCheckRangeIfDiskIsEmptyHybrid)
    {
        DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    //--- too big blockCount (check argument's verifying)
    Y_UNIT_TEST(ShouldntCheckRangeWithBigBlockCountSSDNonreplicated)
    {
        DoTestShouldntCheckRangeWithBigBlockCount(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldntCheckRangeWithBigBlockCountMirror2)
    {
        DoTestShouldntCheckRangeWithBigBlockCount(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2);
    }

    Y_UNIT_TEST(ShouldntCheckRangeWithBigBlockCountMirror3)
    {
        DoTestShouldntCheckRangeWithBigBlockCount(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3);
    }

    Y_UNIT_TEST(ShouldntCheckRangeWithBigBlockCountSSD)
    {
        DoTestShouldntCheckRangeWithBigBlockCount(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldntCheckRangeWithBigBlockCountHDD)
    {
        DoTestShouldntCheckRangeWithBigBlockCount(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldntCheckRangeWithBigBlockCountHybrid)
    {
        DoTestShouldntCheckRangeWithBigBlockCount(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    //--- check same data return same checksums
    Y_UNIT_TEST(
        ShouldGetSameChecksumsWhileCheckRangeEqualBlocksSSDNonreplicated)
    {
        DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldGetSameChecksumsWhileCheckRangeEqualBlocksMirror2)
    {
        DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2);
    }

    Y_UNIT_TEST(ShouldGetSameChecksumsWhileCheckRangeEqualBlocksMirror3)
    {
        DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3);
    }

    Y_UNIT_TEST(ShouldGetSameChecksumsWhileCheckRangeEqualBlocksSSD)
    {
        DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldGetSameChecksumsWhileCheckRangeEqualBlocksHDD)
    {
        DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldGetSameChecksumsWhileCheckRangeEqualBlocksHybrid)
    {
        DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    //--- check different data return different checksums
    Y_UNIT_TEST(ShouldGetDifferentChecksumsWhileCheckRangeSSDNonreplicated)
    {
        DoTestShouldGetDifferentChecksumsWhileCheckRange(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldGetDifferentChecksumsWhileCheckRangeMirror2)
    {
        DoTestShouldGetDifferentChecksumsWhileCheckRange(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2);
    }

    Y_UNIT_TEST(ShouldGetDifferentChecksumsWhileCheckRangeMirror3)
    {
        DoTestShouldGetDifferentChecksumsWhileCheckRange(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3);
    }

    Y_UNIT_TEST(ShouldGetDifferentChecksumsWhileCheckRangeSSD)
    {
        DoTestShouldGetDifferentChecksumsWhileCheckRange(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldGetDifferentChecksumsWhileCheckRangeHDD)
    {
        DoTestShouldGetDifferentChecksumsWhileCheckRange(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldGetDifferentChecksumsWhileCheckRangeHybrid)
    {
        DoTestShouldGetDifferentChecksumsWhileCheckRange(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    //--- check the algorithm for checksum's creation

    Y_UNIT_TEST(ShouldCheckRangeChecksumAlgorithmSSDNonreplicated)
    {
        DoTestShouldCheckRangeChecksumAlgorithm(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldCheckRangeChecksumAlgorithmMirror2)
    {
        DoTestShouldCheckRangeChecksumAlgorithm(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2);
    }

    Y_UNIT_TEST(ShouldCheckRangeChecksumAlgorithmMirror3)
    {
        DoTestShouldCheckRangeChecksumAlgorithm(
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR3);
    }

    Y_UNIT_TEST(ShouldCheckRangeChecksumAlgorithmSSD)
    {
        DoTestShouldCheckRangeChecksumAlgorithm(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldCheckRangeChecksumAlgorithmHDD)
    {
        DoTestShouldCheckRangeChecksumAlgorithm(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldCheckRangeChecksumAlgorithmHybrid)
    {
        DoTestShouldCheckRangeChecksumAlgorithm(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    //--- check response with IO error for non-mirror disks
    Y_UNIT_TEST(ShouldCheckRangeWithBrokenBlocksSSDNonreplicated)
    {
        DoTestShouldCheckRangeWithBrokenBlocks(
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
    }

    Y_UNIT_TEST(ShouldCheckRangeWithBrokenBlocksSSD)
    {
        DoTestShouldCheckRangeWithBrokenBlocks(
            NCloud::NProto::STORAGE_MEDIA_SSD);
    }

    Y_UNIT_TEST(ShouldCheckRangeWithBrokenBlocksHDD)
    {
        DoTestShouldCheckRangeWithBrokenBlocks(
            NCloud::NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldCheckRangeWithBrokenBlocksHybrid)
    {
        DoTestShouldCheckRangeWithBrokenBlocks(
            NCloud::NProto::STORAGE_MEDIA_HYBRID);
    }

    Y_UNIT_TEST(ShouldCheckRangeAcrossStripesOfMultipartitionVolume)
    {
        DoTestShouldCheckRangeOfMultipartitionVolume(2, 9);
    }

    Y_UNIT_TEST(ShouldCheckRangeInsideOneStripeOfMultipartitionVolume)
    {
        DoTestShouldCheckRangeOfMultipartitionVolume(5, 2);
    }

    Y_UNIT_TEST(ShouldReplyToCheckRangeWithHighestErrorOfAllPartitions)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);
        CreateMultipartitionCheckRangeVolume(volume);

        ui32 failedResponses = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() != TEvVolume::EvCheckRangeResponse)
                {
                    return false;
                }

                // The disk is empty, so only partition responses succeed.
                // The merged failure passes on unchanged.
                auto& record =
                    event->Get<TEvVolume::TEvCheckRangeResponse>()->Record;
                if (HasError(record)) {
                    return false;
                }

                ++failedResponses;
                record.ClearDiskChecksums();
                *record.MutableError() = MakeError(
                    failedResponses == 1 ? E_REJECTED : E_IO,
                    TStringBuilder() << "failure " << failedResponses);
                return false;
            });

        volume.SendCheckRangeRequest("vol0", 2, 9);
        const auto response = volume.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL(2, failedResponses);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            "failure 2",
            response->GetError().GetMessage());
        UNIT_ASSERT(!response->Record.HasDiskChecksums());
    }

    Y_UNIT_TEST(ShouldRejectCheckRangeWithoutChecksumsIfPartitionIsUnreachable)
    {
        DoTestShouldCheckRangeWithUndeliveredPartitionRequest(S_OK, E_REJECTED);
    }

    Y_UNIT_TEST(ShouldKeepHighestCheckRangeErrorIfPartitionIsUnreachable)
    {
        DoTestShouldCheckRangeWithUndeliveredPartitionRequest(E_IO, E_IO);
    }

    Y_UNIT_TEST(ShouldRejectCheckRangeWithTooManyBlocksOfMultipartitionVolume)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume(*runtime);
        CreateMultipartitionCheckRangeVolume(volume);

        for (const ui64 blocksCount: {Max<ui64>(), ui64{Max<ui32>()} + 3}) {
            auto request = std::make_unique<TEvVolume::TEvCheckRangeRequest>();
            request->Record.SetDiskId("vol0");
            request->Record.SetBlocksCount(blocksCount);
            volume.SendToPipe(std::move(request));

            const auto response = volume.RecvCheckRangeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldReplyToCheckRangeWithFailedBlobsOfAllPartitions)
    {
        NProto::TStorageServiceConfig config;
        config.SetWriteBlobThreshold(4_KB);
        auto runtime = PrepareTestActorRuntime(config);
        TVolumeClient volume(*runtime);
        const auto clientInfo = CreateMultipartitionCheckRangeVolume(volume);

        volume.WriteBlocks(
            TBlockRange64::WithLength(0, 16),
            clientInfo.GetClientId(),
            'a');

        using TCheckIntegrityResult = TEvBlobStorage::TEvCheckIntegrityResult;
        TVector<TString> lostBlobIds;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvBlobStorage::EvCheckIntegrityResult)
                {
                    auto* msg = event->Get<TCheckIntegrityResult>();
                    msg->PlacementStatus =
                        TCheckIntegrityResult::PS_BLOB_IS_LOST;
                    lostBlobIds.push_back(msg->Id.ToString());
                }
                return false;
            });

        // Blocks 2-3 and 8-10 are in partition 0, blocks 4-7 in partition 1.
        // Each partition holds its blocks in one blob.
        volume.SendCheckRangeRequest("vol0", 2, 9);
        const auto response = volume.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_IO,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(2, lostBlobIds.size());

        const auto& record = response->Record;
        TVector<TString> failedBlobIds;
        for (const auto& failedBlob: record.GetFailedBlobs()) {
            failedBlobIds.push_back(failedBlob.GetBlobId());
        }
        Sort(lostBlobIds);
        Sort(failedBlobIds);
        ASSERT_VECTORS_EQUAL(lostBlobIds, failedBlobIds);
        UNIT_ASSERT_VALUES_EQUAL(2, record.GetIntegrityCheckedBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(9, record.GetIntegrityCheckedBlockCount());
    }
    ////////////////////////////////////////////////////////////////////////////

    void DoShouldReceiveDeviceOperationStartedAndFinished(bool useRdma)
    {
        const ui64 expectedBlockCount =
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize;
        const ui64 expectedDeviceCount = 2;

        std::shared_ptr<TRdmaClientTest> rdmaClient =
            useRdma ? std::make_shared<TRdmaClientTest>() : nullptr;

        NProto::TStorageServiceConfig config;
        config.SetAcquireNonReplicatedDevices(true);
        config.SetDeviceOperationTrackingFrequency(1);

        if (rdmaClient) {
            config.SetUseRdma(true);
            config.SetUseNonreplicatedRdmaActor(true);
        }

        auto state = MakeIntrusive<TDiskRegistryState>();
        state->ReplicaCount = 1;
        auto runtime = PrepareTestActorRuntime(
            config,
            state,
            {}, // featuresConfig
            rdmaClient);

        TVolumeClient volume(*runtime);

        volume.UpdateVolumeConfig(
            0,
            0,
            0,
            0,
            false,
            1,
            NCloud::NProto::STORAGE_MEDIA_SSD_MIRROR2,
            expectedBlockCount * expectedDeviceCount);

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        if (rdmaClient) {
            rdmaClient->InitAllEndpoints();
        }

        TSet<ui64> startedSeen;
        TSet<ui64> finishedSeen;
        std::optional<TDeviceOperationTracker::ERequestType> RequestType;

        auto filter = [&](TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() ==
                TEvVolumePrivate::EvDiskRegistryDeviceOperationStarted)
            {
                auto* msg = event->Get<
                    TEvVolumePrivate::TEvDiskRegistryDeviceOperationStarted>();
                RequestType = msg->RequestType;
                auto [it, inserted] = startedSeen.insert(msg->OperationId);
                UNIT_ASSERT_VALUES_EQUAL(true, inserted);
            } else if (
                event->GetTypeRewrite() ==
                TEvVolumePrivate::EvDiskRegistryDeviceOperationFinished)
            {
                auto* msg = event->Get<
                    TEvVolumePrivate::TEvDiskRegistryDeviceOperationFinished>();
                auto [it, inserted] = finishedSeen.insert(msg->OperationId);
                UNIT_ASSERT_VALUES_EQUAL(true, inserted);
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        runtime->SetObserverFunc(filter);

        auto checkRead =
            [&](const TBlockRange64& range, size_t expectedRequestCount)
        {
            const size_t before = startedSeen.size();
            UNIT_ASSERT_VALUES_EQUAL(before, finishedSeen.size());

            volume.ReadBlocks(range, clientInfo.GetClientId());
            runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(
                startedSeen.size(),
                before + expectedRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(
                finishedSeen.size(),
                before + expectedRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(
                TDeviceOperationTracker::ERequestType::Read,
                *RequestType);
        };

        auto checkWrite =
            [&](const TBlockRange64& range, size_t expectedRequestCount)
        {
            const size_t before = startedSeen.size();
            UNIT_ASSERT_VALUES_EQUAL(before, finishedSeen.size());

            volume.WriteBlocks(
                range,
                clientInfo.GetClientId(),
                GetBlockContent('X'));
            runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(
                startedSeen.size(),
                before + expectedRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(
                finishedSeen.size(),
                before + expectedRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(
                TDeviceOperationTracker::ERequestType::Write,
                *RequestType);
        };

        auto checkZero =
            [&](const TBlockRange64& range, size_t expectedRequestCount)
        {
            const size_t before = startedSeen.size();
            UNIT_ASSERT_VALUES_EQUAL(before, finishedSeen.size());

            volume.ZeroBlocks(range, clientInfo.GetClientId());
            runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(
                startedSeen.size(),
                before + expectedRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(
                finishedSeen.size(),
                before + expectedRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(
                TDeviceOperationTracker::ERequestType::Zero,
                *RequestType);
        };

        // Validate not on the device's border
        checkRead(TBlockRange64::MakeOneBlock(1), 1);
        checkWrite(TBlockRange64::MakeOneBlock(1), 2);
        checkZero(TBlockRange64::MakeOneBlock(1), 2);

        // Validate on the device's border.
        checkRead(TBlockRange64::WithLength(expectedBlockCount - 1, 2), 2);
        checkWrite(TBlockRange64::WithLength(expectedBlockCount - 1, 2), 4);
        checkZero(TBlockRange64::WithLength(expectedBlockCount - 1, 2), 4);
    }

    Y_UNIT_TEST(ShouldReceiveDeviceOperationStartedAndFinished)
    {
        DoShouldReceiveDeviceOperationStartedAndFinished(false);
    }

    Y_UNIT_TEST(ShouldReceiveDeviceOperationStartedAndFinishedRdma)
    {
        DoShouldReceiveDeviceOperationStartedAndFinished(true);
    }

    Y_UNIT_TEST(ShouldKillWrappersOnPartitionDeath)
    {
        const ui64 volumeBlockCount =
            DefaultDeviceBlockSize * DefaultDeviceBlockCount / DefaultBlockSize;

        auto runtime = PrepareTestActorRuntime();
        runtime->RegisterService(
            MakeVolumeProxyServiceId(),
            runtime->AllocateEdgeActor(),
            0);

        NActors::TActorId followerActorId;

        NActors::TActorId partActorId;

        runtime->SetRegistrationObserverFunc(
            [&](TTestActorRuntimeBase& runtime,
                const TActorId& parentId,
                const TActorId& actorId)
            {
                Y_UNUSED(parentId);
                auto* actor = runtime.FindActor(actorId);
                if (dynamic_cast<TFollowerDiskActor*>(actor)) {
                    followerActorId = actorId;
                } else if (dynamic_cast<TPartitionActor*>(actor)) {
                    partActorId = actorId;
                }
            });

        TVolumeClient volume1(*runtime, 0, TestVolumeTablets[0]);
        volume1.CreateVolume(volume1.CreateUpdateVolumeConfigRequest(
            0,
            0,
            0,
            0,
            false,
            1,
            NProto::STORAGE_MEDIA_SSD,
            7 * 1024,   // block count per partition
            "vol1"));
        volume1.WaitReady();

        TVolumeClient volume2(*runtime, 0, TestVolumeTablets[1]);
        volume2.CreateVolume(volume2.CreateUpdateVolumeConfigRequest(
            0,
            0,
            0,
            0,
            false,
            1,
            NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            volumeBlockCount,   // block count per partition
            "vol2"));
        volume2.WaitReady();

        auto forwardRequest = [&](TAutoPtr<IEventHandle>& event, TString diskId)
        {
            if (diskId == "vol1") {
                volume1.ForwardToPipe(event);
            } else if (diskId == "vol2") {
                volume2.ForwardToPipe(event);
            } else {
                UNIT_ASSERT_C(
                    false,
                    TStringBuilder() << "Unknown disk id: " << diskId);
            }
        };

        auto volumeProxyRequestHandler =
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
        {
            if (event->Recipient == MakeVolumeProxyServiceId()) {
                if (event->GetTypeRewrite() ==
                    TEvService::EvUpdateLinkOnFollowerRequest)
                {
                    auto* msg =
                        event->Get<TEvService::TEvUpdateLinkOnFollowerRequest>();
                    forwardRequest(event, msg->Record.GetDiskId());
                }

                return true;
            }
            return false;
        };

        runtime->SetEventFilter(volumeProxyRequestHandler);

        TLeaderFollowerLink link{
            .LinkUUID = "",
            .LeaderDiskId = "vol1",
            .LeaderCellId = "su1",
            .FollowerDiskId = "vol2",
            // Both volumes use the local VolumeProxy in this fixture.
            .FollowerCellId = "su1"};
        {
            // Create link
            auto response = volume1.LinkLeaderVolumeToFollower(link);
            link.LinkUUID = response->Record.GetLinkUUID();

            // Reboot tablet
            volume1.RebootTablet();
            volume1.WaitReady();
        }

        const auto partitionTabletId = NKikimr::MakeTabletID(0, HiveId, 2);

        auto actorId = runtime->AllocateEdgeActor(0);

        using EState = TFollowerDiskInfo::EState;
        auto follower = TFollowerDiskInfo{
            .Link = link,
            .CreatedAt = TInstant::Now(),
            .State = EState::Preparing,
            .MediaKind = NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            .MigratedBytes = 1_MB};

        auto response = volume1.UpdateFollowerState(follower);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            EState::Preparing,
            response->Follower.State);
        UNIT_ASSERT_VALUES_EQUAL(1_MB, response->Follower.MigratedBytes);

        UNIT_ASSERT(followerActorId);

        THashSet<TActorId> deadActors;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvents::TEvPoisonTaken::EventType) {
                    deadActors.emplace(event->Sender);
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto firstFollower = followerActorId;

        runtime->SendToPipe(
            partitionTabletId,
            actorId,
            new TEvents::TEvPoisonPill(),
            0,
            GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEvent<TEvents::TEvPoisonTaken>(
            handle,
            TDuration::Seconds(1));

        runtime->DispatchEvents({}, TDuration::MilliSeconds(10));

        UNIT_ASSERT(deadActors.contains(firstFollower));
    }

    Y_UNIT_TEST(ShouldOverrideBlockDigestGenerator)
    {
        TLockFreeQueue<IProfileLog::TRecord> recordsQueue;

        auto runtime = PrepareTestActorRuntime(
            {},      // storageServiceConfig
            {},      // diskRegistryState
            {},      // featuresConfig
            {},      // rdmaClient
            {},      // diskAgentStates
            false,   // debugActorRegistration
            std::make_shared<TTestProfileLog>(recordsQueue));

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();

        volume.WaitReady();

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        {
            NProto::TStorageServiceConfig patch;
            patch.SetBlockDigestsEnabled(true);
            volume.ChangeStorageConfig(std::move(patch));
        }

        volume.WriteBlocksLocal(
            TBlockRange64::MakeOneBlock(1),
            clientInfo.GetClientId(),
            GetBlockContent(1));

        volume.WriteBlocksLocal(
            TBlockRange64::MakeOneBlock(2),
            clientInfo.GetClientId(),
            GetBlockContent(2));

        TVector<IProfileLog::TRecord> records;

        runtime->DispatchEvents(
            {
                .CustomFinalCondition =
                    [&]
                {
                    recordsQueue.DequeueAll(&records);
                    return records.size() == 2;
                },
            },
            TDuration::Seconds(15));

        UNIT_ASSERT_VALUES_EQUAL(2, records.size());

        {
            const auto& record = records[0];
            UNIT_ASSERT_VALUES_EQUAL("vol0", record.DiskId);
            auto* req = std::get_if<IProfileLog::TReadWriteRequestBlockInfos>(
                &record.Request);
            UNIT_ASSERT_C(req, record.Request.index());
            UNIT_ASSERT_VALUES_EQUAL(
                EBlockStoreRequest::WriteBlocks,
                req->RequestType);
            UNIT_ASSERT_VALUES_EQUAL(1, req->BlockInfos.size());

            UNIT_ASSERT_VALUES_EQUAL(1, req->BlockInfos[0].BlockIndex);
            UNIT_ASSERT_VALUES_UNEQUAL(0, req->BlockInfos[0].Checksum);
        }

        {
            const auto& record = records[1];
            UNIT_ASSERT_VALUES_EQUAL("vol0", record.DiskId);
            auto* req = std::get_if<IProfileLog::TReadWriteRequestBlockInfos>(
                &record.Request);
            UNIT_ASSERT_C(req, record.Request.index());
            UNIT_ASSERT_VALUES_EQUAL(
                EBlockStoreRequest::WriteBlocks,
                req->RequestType);
            UNIT_ASSERT_VALUES_EQUAL(1, req->BlockInfos.size());

            UNIT_ASSERT_VALUES_EQUAL(2, req->BlockInfos[0].BlockIndex);
            UNIT_ASSERT_VALUES_UNEQUAL(0, req->BlockInfos[0].Checksum);
        }
    }

    void CheckBootInfoReporting(EVolumeStartMode startMode)
    {
        auto runtime = TTestRuntimeBuilder().With(startMode).Build();
        TTabletStorageInfoPtr storageInfo = CreateTestTabletInfo(
            TestVolumeTablets[0],
            TTabletTypes::BlockStoreVolume);
        TTabletBootInfoObserver bootInfo(*runtime, *storageInfo);

        // No Volume config, mount or endpoint is needed to capture a boot.
        runtime->DispatchEvents(
            {.CustomFinalCondition = [&]
             { return bootInfo.GetBootCount() && bootInfo.GetReportCount(); }},
            WaitTimeout);
        bootInfo.CheckReports();

        TVolumeClient volume(*runtime);
        volume.UpdateVolumeConfig();
        volume.WaitReady();
        bootInfo.CheckReports();
        UNIT_ASSERT_VALUES_EQUAL(
            volume.StatVolume()->Record.GetVolumeGeneration(),
            bootInfo.GetLastGeneration());

        const auto generation = bootInfo.GetLastGeneration();
        const auto reportCount = bootInfo.GetReportCount();
        volume.RebootTablet();
        volume.WaitReady();

        bootInfo.CheckReports();
        UNIT_ASSERT_GT(bootInfo.GetReportCount(), reportCount);
        UNIT_ASSERT_GT(bootInfo.GetLastGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(
            volume.StatVolume()->Record.GetVolumeGeneration(),
            bootInfo.GetLastGeneration());
    }

    Y_UNIT_TEST(ShouldReportHiveLocalBootInfoBeforeMount)
    {
        CheckBootInfoReporting(EVolumeStartMode::ONLINE);
    }

    Y_UNIT_TEST(ShouldReportBootInfoForExternallyStartedVolume)
    {
        CheckBootInfoReporting(EVolumeStartMode::MOUNTED);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
