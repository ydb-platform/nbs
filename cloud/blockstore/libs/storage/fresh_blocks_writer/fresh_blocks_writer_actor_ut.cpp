#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/storage/api/fresh_blocks_writer.h>
#include <cloud/blockstore/libs/storage/fresh_blocks_writer/fresh_blocks_writer_actor.h>
#include <cloud/blockstore/libs/storage/partition/part.h>
#include <cloud/blockstore/libs/storage/partition/part_actor.h>
#include <cloud/blockstore/libs/storage/partition/part_events_private.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>
#include <cloud/blockstore/libs/storage/testlib/test_env.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>
#include <cloud/blockstore/libs/storage/testlib/ut_helpers.h>

#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/tablet/model/commit.h>

#include <library/cpp/testing/unittest/registar.h>

#include <cmath>
#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;
using namespace NKikimr;
using namespace NCloud::NStorage;
using namespace NLWTrace;
using namespace NPartition;
using namespace std::chrono_literals;

using namespace std::chrono_literals;

namespace {

////////////////////////////////////////////////////////////////////////////////

TString GetBlockContent(char fill = 0, size_t size = DefaultBlockSize)
{
    return TString(size, fill);
}

TString GetBlocksContent(
    char fill = 0,
    ui32 blockCount = 1,
    size_t blockSize = DefaultBlockSize)
{
    TString result;
    for (ui32 i = 0; i < blockCount; ++i) {
        result += GetBlockContent(fill, blockSize);
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration WaitTimeout = TDuration::Seconds(5);
constexpr ui32 DataChannelOffset = 3;
const TActorId VolumeActorId(0, "VVV");

////////////////////////////////////////////////////////////////////////////////

class TFreshBlocksWriterClient
{
private:
    TTestActorRuntime& Runtime;
    ui32 NodeIdx = 0;
    TActorId FreshBlocksWriterActor;

    const TActorId Sender;

public:
    TFreshBlocksWriterClient(
        TTestActorRuntime& runtime,
        TActorId freshBlocksWriterActor,
        ui32 nodeIdx = 0)
        : Runtime(runtime)
        , NodeIdx(nodeIdx)
        , FreshBlocksWriterActor(freshBlocksWriterActor)
        , Sender(runtime.AllocateEdgeActor(NodeIdx))
    {}

    void SetFreshBlocksWriterActor(TActorId freshBlocksWriterActor)
    {
        FreshBlocksWriterActor = freshBlocksWriterActor;
    }

    void Send(IEventBasePtr event, ui64 cookie = 0)
    {
        Runtime.SendAsync(new IEventHandle(
            FreshBlocksWriterActor,
            Sender,
            event.release(),
            0,
            cookie));
    }

    template <typename TResponse>
    std::unique_ptr<TResponse> RecvResponse()
    {
        TAutoPtr<IEventHandle> handle;
        Runtime.GrabEdgeEventRethrow<TResponse>(handle, WaitTimeout);

        UNIT_ASSERT_C(handle, TypeName<TResponse>() << " is expected");
        return std::unique_ptr<TResponse>(
            handle->Release<TResponse>().Release());
    }

    auto CreateWaitReadyRequest()
    {
        return std::make_unique<
            NFreshBlocksWriter::TEvFreshBlocksWriter::TEvWaitReadyRequest>();
    }

    std::unique_ptr<TEvService::TEvWriteBlocksRequest> CreateWriteBlocksRequest(
        const TBlockRange32& writeRange,
        char fill = '0')
    {
        auto blockContent = GetBlockContent(fill);

        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        request->Record.SetStartIndex(writeRange.Start);

        auto& buffers = *request->Record.MutableBlocks()->MutableBuffers();
        for (ui32 i = 0; i < writeRange.Size(); ++i) {
            *buffers.Add() = blockContent;
        }

        return request;
    }

    std::unique_ptr<TEvService::TEvWriteBlocksRequest> CreateWriteBlocksRequest(
        ui32 blockIndex,
        char fill = '0')
    {
        return CreateWriteBlocksRequest(
            TBlockRange32::WithLength(blockIndex, 1),
            fill);
    }

    std::unique_ptr<TEvService::TEvReadBlocksRequest> CreateReadBlocksRequest(
        const TBlockRange32& range,
        const TString& checkpointId = {})
    {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(range.Start);
        request->Record.SetBlocksCount(range.Size());
        request->Record.SetCheckpointId(checkpointId);
        return request;
    }

    std::unique_ptr<TEvService::TEvReadBlocksRequest> CreateReadBlocksRequest(
        ui32 blockIndex,
        const TString& checkpointId = {})
    {
        return CreateReadBlocksRequest(
            TBlockRange32::WithLength(blockIndex, 1),
            checkpointId);
    }

    std::unique_ptr<TEvService::TEvWriteBlocksLocalRequest>
    CreateWriteBlocksLocalRequest(
        const TBlockRange32& writeRange,
        TGuardedSgList sglist,
        ui64 blockSize)
    {
        auto request =
            std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
        request->Record.SetStartIndex(writeRange.Start);
        request->Record.SetBlockSize(blockSize);
        request->Record.Sglist = std::move(sglist);
        request->Record.BlocksCount = writeRange.Size();
        return request;
    }

    std::unique_ptr<TEvService::TEvWriteBlocksLocalRequest>
    CreateWriteBlocksLocalRequest(
        const TBlockRange32& writeRange,
        TStringBuf blockContent)
    {
        TSgList sglist;
        sglist.resize(
            writeRange.Size(),
            {blockContent.data(), blockContent.size()});

        return CreateWriteBlocksLocalRequest(
            writeRange,
            TGuardedSgList(std::move(sglist)),
            blockContent.size() / writeRange.Size());
    }


    std::unique_ptr<TEvService::TEvWriteBlocksLocalRequest>
    CreateWriteBlocksLocalRequest(
        ui32 blockIndex,
        TStringBuf blockContent)
    {
        return CreateWriteBlocksLocalRequest(
            TBlockRange32::MakeClosedInterval(blockIndex, blockIndex),
            std::move(blockContent));
    }

    std::unique_ptr<TEvService::TEvZeroBlocksRequest> CreateZeroBlocksRequest(
        ui32 blockIndex)
    {
        auto request = std::make_unique<TEvService::TEvZeroBlocksRequest>();
        request->Record.SetStartIndex(blockIndex);
        request->Record.SetBlocksCount(1);
        return request;
    }

    std::unique_ptr<TEvService::TEvZeroBlocksRequest> CreateZeroBlocksRequest(
        const TBlockRange32& writeRange)
    {
        auto request = std::make_unique<TEvService::TEvZeroBlocksRequest>();
        request->Record.SetStartIndex(writeRange.Start);
        request->Record.SetBlocksCount(writeRange.Size());
        return request;
    }

    std::unique_ptr<TEvPartition::TEvDrainRequest> CreateDrainRequest()
    {
        return std::make_unique<TEvPartition::TEvDrainRequest>();
    }

#define BLOCKSTORE_DECLARE_METHOD(name, ns)                                    \
    template <typename... Args>                                                \
    void Send##name##Request(Args&&... args)                                   \
    {                                                                          \
        auto request = Create##name##Request(std::forward<Args>(args)...);     \
        Send(std::move(request));                                              \
    }                                                                          \
                                                                               \
    std::unique_ptr<ns::TEv##name##Response> Recv##name##Response()            \
    {                                                                          \
        return RecvResponse<ns::TEv##name##Response>();                        \
    }                                                                          \
                                                                               \
    template <typename... Args>                                                \
    std::unique_ptr<ns::TEv##name##Response> name(Args&&... args)              \
    {                                                                          \
        auto request = Create##name##Request(std::forward<Args>(args)...);     \
        Send(std::move(request));                                              \
                                                                               \
        auto response = RecvResponse<ns::TEv##name##Response>();               \
        UNIT_ASSERT_C(                                                         \
            SUCCEEDED(response->GetStatus()),                                  \
            response->GetErrorReason());                                       \
        return response;                                                       \
    }                                                                          \
// BLOCKSTORE_DECLARE_METHOD

    BLOCKSTORE_FRESH_BLOCKS_WRITER_REQUESTS(
        BLOCKSTORE_DECLARE_METHOD,
        NFreshBlocksWriter::TEvFreshBlocksWriter);

    BLOCKSTORE_PARTITION_REQUESTS_FWD_SERVICE(
        BLOCKSTORE_DECLARE_METHOD,
        TEvService)
    BLOCKSTORE_PARTITION_REQUESTS_FWD_VOLUME(
        BLOCKSTORE_DECLARE_METHOD,
        TEvVolume)
    BLOCKSTORE_DECLARE_METHOD(Drain, TEvPartition)

#undef BLOCKSTORE_DECLARE_METHOD
};

////////////////////////////////////////////////////////////////////////////////

NProto::TStorageServiceConfig DefaultConfig(ui32 flushBlobSizeThreshold = 4_KB)
{
    NProto::TStorageServiceConfig config;
    config.SetFlushBlobSizeThreshold(flushBlobSizeThreshold);
    config.SetFreshByteCountThresholdForBackpressureHDD(400_KB);
    config.SetFreshByteCountThresholdForBackpressureSSD(400_KB);
    config.SetFreshByteCountLimitForBackpressureHDD(1200_KB);
    config.SetFreshByteCountLimitForBackpressureSSD(1200_KB);
    config.SetFreshByteCountFeatureMaxValue(6);
    config.SetCollectGarbageThreshold(10);
    config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(1_GB);
    config.SetFreshChannelWriteRequestsEnabled(true);
    config.SetFreshChannelZeroRequestsEnabled(true);
    config.SetFreshBlocksWriterEnabled(true);

    return config;
}

TDiagnosticsConfigPtr CreateTestDiagnosticsConfig()
{
    NProto::TDiagnosticsConfig config;
    config.SetPassTraceIdToBlobstorage(true);
    return std::make_shared<TDiagnosticsConfig>(std::move(config));
}

////////////////////////////////////////////////////////////////////////////////

struct TTestPartitionInfo
{
    TString DiskId = "test";
    TString BaseDiskId;
    TString BaseDiskCheckpointId;
    ui64 TabletId = TestTabletId;
    ui64 BaseTabletId = 0;
    NCloud::NProto::EStorageMediaKind MediaKind =
        NCloud::NProto::STORAGE_MEDIA_SSD;
    TMaybe<ui32> MaxBlocksInBlob;
};

////////////////////////////////////////////////////////////////////////////////

NProto::TPartitionConfig GetPartitionConfig(
    TTestPartitionInfo partitionInfo,
    ui32 blockCount,
    ui32 channelCount,
    ui32 freshChannelCount)
{
    NProto::TPartitionConfig partConfig;

    partConfig.SetDiskId(partitionInfo.DiskId);
    partConfig.SetBaseDiskId(partitionInfo.BaseDiskId);
    partConfig.SetBaseDiskCheckpointId(partitionInfo.BaseDiskCheckpointId);
    partConfig.SetBaseDiskTabletId(partitionInfo.BaseTabletId);
    partConfig.SetStorageMediaKind(partitionInfo.MediaKind);

    partConfig.SetBlockSize(DefaultBlockSize);
    partConfig.SetBlocksCount(blockCount);

    if (partitionInfo.MaxBlocksInBlob) {
        partConfig.SetMaxBlocksInBlob(*partitionInfo.MaxBlocksInBlob);
    }

    auto* cps = partConfig.MutableExplicitChannelProfiles();
    cps->Add()->SetDataKind(static_cast<ui32>(EChannelDataKind::System));
    cps->Add()->SetDataKind(static_cast<ui32>(EChannelDataKind::Log));
    cps->Add()->SetDataKind(static_cast<ui32>(EChannelDataKind::Index));

    for (ui32 i = 0; i < channelCount - DataChannelOffset - freshChannelCount; ++i) {
        cps->Add()->SetDataKind(static_cast<ui32>(EChannelDataKind::Merged));
    }

    for (ui32 i = 0; i < freshChannelCount; ++i) {
        cps->Add()->SetDataKind(static_cast<ui32>(EChannelDataKind::Fresh));
    }

    return partConfig;
}


////////////////////////////////////////////////////////////////////////////////

struct TConfigs
{
    TStorageConfigPtr StorageConfig;
    TDiagnosticsConfigPtr DiagnosticsConfig;
};

struct TMyTestEnv : public TTestEnv
{
    std::shared_ptr<TConfigs> Configs;
    NProto::TPartitionConfig PartitionConfig;

    TActorId PartitionActorId = {};
    TActorId FreshBlocksWriterActorId = {};

    ui64 PartitionTabletId = 0;

    TMyTestEnv()
        : TTestEnv(
              0,
              1,
              6,   // nchannels
              6    // ngroups
          )
    {}

    template <typename... TArgs>
    TMyTestEnv(TArgs&&... args)
        : TTestEnv(std::forward<TArgs>(args)...)
    {}

    TFreshBlocksWriterClient GetFreshBlocksWriterClient() {
        return {GetRuntime(), FreshBlocksWriterActorId};
    }

    TPartitionClient GetPartitionClient() {
        return {GetRuntime(), 0, PartitionTabletId};
    }

    void SetupRegisterObserver()
    {
        GetRuntime().SetRegistrationObserverFunc(
            [&](TTestActorRuntimeBase& runtime,
                const TActorId& parentId,
                const TActorId& actorId)
            {
                Y_UNUSED(parentId);
                auto actor =
                    dynamic_cast<TPartitionActor*>(runtime.FindActor(actorId));
                if (actor) {
                    PartitionActorId = actorId;

                    FreshBlocksWriterActorId = runtime.Register(
                        std::make_unique<
                            NFreshBlocksWriter::TFreshBlocksWriterActor>(
                            Configs->StorageConfig,
                            PartitionConfig,
                            EStorageAccessMode::Default,
                            TestTabletId,
                            0,
                            1,
                            actorId,
                            VolumeActorId,
                            Configs->DiagnosticsConfig,
                            CreateBlockDigestGeneratorStub(),
                            CreateProfileLogStub())
                            .release());
                }
            });
    }
};

void InitLogSettings(TTestActorRuntime& runtime)
{
    for (ui32 i = TBlockStoreComponents::START; i < TBlockStoreComponents::END;
         ++i)
    {
        runtime.SetLogPriority(i, NLog::PRI_DEBUG);
    }
    runtime.SetLogPriority(NKikimrServices::BS_NODE, NLog::PRI_ERROR);
}

void InitTestActorRuntime(
    TMyTestEnv& env,
    const NProto::TStorageServiceConfig& config = DefaultConfig(),
    ui64 blocksCount = 1024,
    ui32 channelCount = 6,
    ui32 freshChannelCount = 2)
{
    TTestActorRuntime& runtime = env.GetRuntime();

    {
        env.CreateSubDomain("nbs");
        auto storageConfig = CreateTestStorageConfig(config);
        env.CreateBlockStoreNode(
            "nbs",
            storageConfig,
            CreateTestDiagnosticsConfig());
    }

    const auto tabletId = NKikimr::MakeTabletID(1, HiveId, 1);
    std::unique_ptr<TTabletStorageInfo> tabletInfo(new TTabletStorageInfo());

    tabletInfo->TabletID = tabletId;
    tabletInfo->TabletType = TTabletTypes::BlockStorePartition;
    auto& channels = tabletInfo->Channels;
    channels.resize(channelCount);

    for (ui64 channel = 0; channel < channels.size(); ++channel) {
        channels[channel].Channel = channel;
        channels[channel].Type = TBlobStorageGroupType(BootGroupErasure);
        channels[channel].History.resize(1);
        channels[channel].History[0].FromGeneration = 0;
        const auto gidx =
            channel > DataChannelOffset ? channel - DataChannelOffset : 0;
        channels[channel].History[0].GroupID = env.GetGroupIds()[gidx];
    }

    TTestPartitionInfo partitionInfo;

    auto storageConfig = std::make_shared<TStorageConfig>(
        config,
        std::make_shared<NFeatures::TFeaturesConfig>(
            NCloud::NProto::TFeaturesConfig()));

    NProto::TPartitionConfig partConfig = GetPartitionConfig(
        partitionInfo,
        blocksCount,
        channelCount,
        freshChannelCount);

    auto diagConfig = CreateTestDiagnosticsConfig();

    auto configs = std::make_shared<TConfigs>(
        std::move(storageConfig),
        std::move(diagConfig));

    auto createFunc = [=](const TActorId& owner, TTabletStorageInfo* info)
    {
        auto tablet = CreatePartitionTablet(
            owner,
            info,
            configs->StorageConfig,
            configs->DiagnosticsConfig,
            CreateProfileLogStub(),
            CreateBlockDigestGeneratorStub(),
            partConfig,
            EStorageAccessMode::Default,
            0,   // partitionIndex
            1,   // siblingCount
            VolumeActorId,
            0   // volumeTabletId
        );
        return tablet.release();
    };

    env.SetupRegisterObserver();

    auto bootstrapper =
        CreateTestBootstrapper(runtime, tabletInfo.release(), createFunc);
    runtime.EnableScheduleForActor(bootstrapper);

    env.Configs = configs;
    env.PartitionConfig = partConfig;

    env.PartitionTabletId = tabletId;

    InitLogSettings(runtime);
}

TString GetBlockContent(
    const std::unique_ptr<TEvService::TEvReadBlocksResponse>& response)
{
    if (response->Record.GetBlocks().BuffersSize() == 1) {
        return response->Record.GetBlocks().GetBuffers(0);
    }
    return {};
}

TString GetBlocksContent(
    const std::unique_ptr<TEvService::TEvReadBlocksResponse>& response)
{
    const auto& blocks = response->Record.GetBlocks();

    {
        bool empty = true;
        for (size_t i = 0; i < blocks.BuffersSize(); ++i) {
            if (blocks.GetBuffers(i)) {
                empty = false;
            }
        }

        if (empty) {
            return TString();
        }
    }

    TString result;

    for (size_t i = 0; i < blocks.BuffersSize(); ++i) {
        const auto& block = blocks.GetBuffers(i);
        if (!block) {
            result += GetBlockContent(char(0));
            continue;
        }
        result += block;
    }

    return result;
}

// Fresh-log trims and flushes of the test partition.
struct TFreshLogTrimObserver
{
    // Soft TEvCollectGarbage requests sent to the fresh channels.
    ui32 SoftCollectRequestsSent = 0;
    ui32 TrimsCompleted = 0;
    ui32 TrimsFailed = 0;
    ui32 FlushesCompleted = 0;
    ui64 MaxSelectiveTrimToCommitId = 0;
    // Every blob that got a Keep flag.
    THashSet<ui64> Kept;
    // Fresh blobs in the order they were added to the partition.
    TVector<ui64> FreshBlobCommitIds;

    static bool IsFreshChannel(ui32 channel)
    {
        return channel == 4 || channel == 5;
    }

    void OnEvent(IEventHandle& event)
    {
        switch (event.GetTypeRewrite()) {
            case TEvBlobStorage::EvCollectGarbage: {
                auto* msg = event.Get<TEvBlobStorage::TEvCollectGarbage>();
                if (!IsFreshChannel(msg->Channel) || msg->Hard) {
                    break;
                }
                ++SoftCollectRequestsSent;
                MaxSelectiveTrimToCommitId =
                    Max(MaxSelectiveTrimToCommitId,
                        MakeCommitId(msg->CollectGeneration, msg->CollectStep));
                if (msg->Keep) {
                    for (const auto& blobId: *msg->Keep) {
                        Kept.insert(
                            MakeCommitId(blobId.Generation(), blobId.Step()));
                    }
                }
                break;
            }
            case TEvPartitionCommonPrivate::EvAddFreshBlocksRequest: {
                auto* msg = event.Get<
                    TEvPartitionCommonPrivate::TEvAddFreshBlocksRequest>();
                FreshBlobCommitIds.push_back(msg->CommitId);
                break;
            }
            case TEvPartitionCommonPrivate::EvTrimFreshLogCompleted: {
                auto* msg = event.Get<
                    TEvPartitionCommonPrivate::TEvTrimFreshLogCompleted>();
                ++TrimsCompleted;
                if (FAILED(msg->GetStatus())) {
                    ++TrimsFailed;
                }
                break;
            }
            case TEvPartitionPrivate::EvFlushCompleted:
                ++FlushesCompleted;
                break;
        }
    }

    // SetObserverFunc is deprecated. New tests use Filter.
    TTestActorRuntime::TEventObserver Observer()
    {
        return [this](TAutoPtr<IEventHandle>& event)
        {
            OnEvent(*event);
            return TTestActorRuntime::DefaultObserverFunc(event);
        };
    }

    TTestActorRuntime::TEventFilter Filter()
    {
        return [this](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
        {
            OnEvent(*event);
            return false;
        };
    }
};

ui64 GetFreshBlobsCount(TPartitionClient& partition)
{
    return partition.StatPartition()->Record.GetStats().GetFreshBlobsCount();
}

TTestActorRuntime::TEventObserver StorageStateChanger(
    ui32  flag,
    TMaybe<ui32> groupIdFilter = {})
{
    return [=] (TAutoPtr<IEventHandle>& event) {
        switch (event->GetTypeRewrite()) {
            case TEvBlobStorage::EvPutResult: {
                auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                if (!groupIdFilter.Defined() || *groupIdFilter == msg->GroupId) {
                    const_cast<TStorageStatusFlags&>(msg->StatusFlags).Merge(
                        ui32(NKikimrBlobStorage::StatusIsValid) | ui32(flag)
                    );
                    break;
                }
            }
        }

        return TTestActorRuntime::DefaultObserverFunc(event);
    };
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFreshBlocksWriterTest)
{
    Y_UNIT_TEST(ShouldWaitReady)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        auto req = std::make_unique<TEvVolume::TEvGetPartitionInfoRequest>();
        fbwClient.Send(std::move(req));
        auto response =
            fbwClient.RecvResponse<TEvVolume::TEvGetPartitionInfoResponse>();
        UNIT_ASSERT_C(
            SUCCEEDED(response->GetStatus()),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldAddFreshBlocksBeforeReply)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        bool addFreshBlocksRequestObserved = false;

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);

                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksRequest)
                {
                    addFreshBlocksRequestObserved = true;
                }

                // Drop add fresh blocks response to be sure that we don't wait
                // partition.
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksResponse)
                {
                    return true;
                }

                if (event->GetTypeRewrite() ==
                    TEvService::EvWriteBlocksResponse) {
                    UNIT_ASSERT(addFreshBlocksRequestObserved);
                }

                return false;
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');
    }


    Y_UNIT_TEST(ShouldWriteFreshBlocks)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvService::EvWriteBlocksRequest) {
                    UNIT_ASSERT_VALUES_UNEQUAL(testEnv.PartitionActorId, event->GetRecipientRewrite());
                }

                return false;
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('0'),
            GetBlockContent(fbwClient.ReadBlocks(0)));

        fbwClient.WriteBlocks(1, '1');

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('1'),
            GetBlockContent(fbwClient.ReadBlocks(1)));

        fbwClient.WriteBlocks(2, '2');

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('2'),
            GetBlockContent(fbwClient.ReadBlocks(2)));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('1'),
            GetBlockContent(fbwClient.ReadBlocks(1)));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('0'),
            GetBlockContent(fbwClient.ReadBlocks(0)));
    }

    Y_UNIT_TEST(ShouldPassLargeWritesToPartition)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThresholdSSD(128_KB);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvWriteBlobRequest)
                {
                    UNIT_ASSERT_VALUES_UNEQUAL(
                        testEnv.FreshBlocksWriterActorId,
                        event->GetRecipientRewrite());
                }
                return false;
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(TBlockRange32::WithLength(0, 1024), 'A');

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('A', 1024),
            GetBlocksContent(
                fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 1024))));

        fbwClient.WriteBlocks(TBlockRange32::WithLength(0, 32), 'B');

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('B', 32),
            GetBlocksContent(
                fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 32))));
    }

    Y_UNIT_TEST(ShouldWriteBlocksWithCorrectCommitId)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, DefaultConfig(), 2048);

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        // Partition write
        // 0 1 2 3 4 5 6 7 ...
        // A A A A A A A A ...
        fbwClient.WriteBlocks(TBlockRange32::WithLength(0, 1024), 'A');

        // FBW write
        // 0 1 2 3 4 5 6 7 ...
        // A B A A A A A A ...
        fbwClient.WriteBlocks(1, 'B');

        // FBW write
        // 0 1 2 3 4 5 6 7 ...
        // A B A C C C A A ...
        fbwClient.WriteBlocks(TBlockRange32::WithLength(3, 3), 'C');

        // Partition write
        // 0 1 2 3 4 5 6 7 ...
        // A B A C C D D D ...
        fbwClient.WriteBlocks(TBlockRange32::WithLength(5, 1024), 'D');

        // FBW write
        // 0 1 2 3 4 5 6 7 ...
        // A B A C E E D D ...
        fbwClient.WriteBlocks(TBlockRange32::WithLength(4, 2), 'E');

        auto actualContent = GetBlocksContent(
            fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 7)));

        TStringBuilder expectedContent;
        expectedContent << GetBlockContent('A') << GetBlockContent('B')
                        << GetBlockContent('A') << GetBlockContent('C')
                        << GetBlockContent('E') << GetBlockContent('E')
                        << GetBlockContent('D');

        UNIT_ASSERT_EQUAL(expectedContent, actualContent);
    }

    Y_UNIT_TEST(ShouldSupportWriteBlocksLocalRequest)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        std::unique_ptr<IEventHandle> stolenAddFreshBlocksRequest;

        bool writeBlocksCompletedObserved = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                // Drop add fresh blocks response to be sure that we don't wait
                // partition.
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksRequest)
                {
                    stolenAddFreshBlocksRequest.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        auto partActor = testEnv.PartitionActorId;
        {
            auto content = GetBlockContent('0');
            TSgList sglist;
            sglist.resize(1, {content.data(), content.size()});
            TGuardedSgList guardedSglist(std::move(sglist));
            fbwClient.WriteBlocksLocal(
                TBlockRange32::WithLength(0, 1),
                guardedSglist,
                4_KB);
            guardedSglist.Close();
        }

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                writeBlocksCompletedObserved |=
                    event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvWriteFreshBlocksCompleted;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        runtime.SendAsync(stolenAddFreshBlocksRequest.release());

        runtime.DispatchEvents({}, 10ms);

        UNIT_ASSERT(writeBlocksCompletedObserved);
        // If part actor commits suicide, we will re register new part
        // actor.
        UNIT_ASSERT_VALUES_EQUAL(partActor, testEnv.PartitionActorId);
    }

    Y_UNIT_TEST(ShouldBatchSmallWritesInOneWriteBlobRequest)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThresholdSSD(128_KB);
        config.SetWriteRequestBatchingEnabled(true);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        const ui32 blockCount = 1000;
        ui64 writeBlobRequestCount = 0;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvWriteBlobRequest)
                {
                    ++writeBlobRequestCount;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        for (ui32 i = 0; i < blockCount; ++i) {
            fbwClient.SendWriteBlocksRequest(i, i);
        }

        for (ui32 i = 0; i < blockCount; ++i) {
            auto response = fbwClient.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        const ui64 blocksCountInOneBatch =
            config.GetWriteBlobThresholdSSD() / 4_KB - 1;

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui64>(
                std::ceil((1.0 * blockCount) / blocksCountInOneBatch)),
            writeBlobRequestCount);

        for (ui32 i = 0; i < blockCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(i),
                GetBlockContent(fbwClient.ReadBlocks(i)));
        }
    }

    Y_UNIT_TEST(ShouldBatchZeroRequestsSeparatelyFromWrites)
    {
        for (const bool withWrites: {false, true}) {
            auto config = DefaultConfig();
            config.SetWriteBlobThresholdSSD(16_KB);
            config.SetWriteRequestBatchingEnabled(true);
            config.SetZeroRequestBatchingEnabled(true);

            TMyTestEnv testEnv;
            InitTestActorRuntime(testEnv, config);
            auto& runtime = testEnv.GetRuntime();
            auto partition = testEnv.GetPartitionClient();
            partition.WaitReady();
            auto fbwClient = testEnv.GetFreshBlocksWriterClient();
            fbwClient.WaitReady();

            constexpr ui32 requestCount = 10;
            fbwClient.WriteBlocks(
                TBlockRange32::WithLength(0, 2 * requestCount),
                'x');
            partition.Flush();

            ui32 zeroBlobCount = 0;
            ui32 writeBlobCount = 0;
            runtime.SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvAddFreshBlocksRequest)
                    {
                        const auto* msg =
                            event->Get<TEvPartitionCommonPrivate::
                                           TEvAddFreshBlocksRequest>();
                        if (msg->WriteHandlers.empty()) {
                            ++zeroBlobCount;
                            UNIT_ASSERT_VALUES_EQUAL(
                                requestCount,
                                msg->BlockRanges.size());
                        } else {
                            ++writeBlobCount;
                            UNIT_ASSERT_LT(msg->BlockRanges.size(), 4);
                        }
                    }
                    return TTestActorRuntime::DefaultObserverFunc(event);
                });

            for (ui32 i = 0; i < requestCount; ++i) {
                if (withWrites) {
                    fbwClient.SendWriteBlocksRequest(2 * i + 1, 'a' + i);
                }
                fbwClient.SendZeroBlocksRequest(2 * i);
            }
            for (ui32 i = 0; i < requestCount; ++i) {
                UNIT_ASSERT_C(
                    SUCCEEDED(fbwClient.RecvZeroBlocksResponse()->GetStatus()),
                    i);
                if (withWrites) {
                    UNIT_ASSERT_C(
                        SUCCEEDED(
                            fbwClient.RecvWriteBlocksResponse()->GetStatus()),
                        i);
                }
            }
            fbwClient.Drain();

            UNIT_ASSERT_VALUES_EQUAL(1, zeroBlobCount);
            UNIT_ASSERT_VALUES_EQUAL(withWrites ? 4 : 0, writeBlobCount);
            for (ui32 i = 0; i < requestCount; ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    TString(),
                    GetBlockContent(fbwClient.ReadBlocks(2 * i)),
                    i);
                UNIT_ASSERT_VALUES_EQUAL_C(
                    GetBlockContent(withWrites ? 'a' + i : 'x'),
                    GetBlockContent(fbwClient.ReadBlocks(2 * i + 1)),
                    i);
            }
        }
    }

    Y_UNIT_TEST(ShouldLimitSerializedZeroBlobSize)
    {
        constexpr ui32 requestCount = 1100;
        auto config = DefaultConfig();
        config.SetWriteBlobThresholdSSD(4_KB + 16);
        config.SetZeroRequestBatchingEnabled(true);
        config.SetFlushThresholdSSD(16_MB);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config, requestCount);
        auto& runtime = testEnv.GetRuntime();
        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();
        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        const auto range = TBlockRange32::WithLength(0, requestCount);
        fbwClient.WriteBlocks(range, 'x');
        partition.Flush();

        ui32 zeroBlobCount = 0;
        ui32 persistedRangeCount = 0;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksRequest)
                {
                    using TRequest =
                        TEvPartitionCommonPrivate::TEvAddFreshBlocksRequest;
                    const auto* msg = event->Get<TRequest>();
                    UNIT_ASSERT(msg->WriteHandlers.empty());
                    UNIT_ASSERT_LT(
                        msg->BlobSize,
                        config.GetWriteBlobThresholdSSD());
                    ++zeroBlobCount;
                    persistedRangeCount += msg->BlockRanges.size();
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        for (ui32 i = 0; i < requestCount; ++i) {
            fbwClient.SendZeroBlocksRequest(i);
        }
        for (ui32 i = 0; i < requestCount; ++i) {
            const auto response = fbwClient.RecvZeroBlocksResponse();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
        }
        fbwClient.Drain();
        UNIT_ASSERT_VALUES_EQUAL(2, zeroBlobCount);
        UNIT_ASSERT_VALUES_EQUAL(requestCount, persistedRangeCount);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlocksContent(fbwClient.ReadBlocks(range)));

        partition.RebootTablet();
        partition.WaitReady();
        auto recoveredClient = testEnv.GetFreshBlocksWriterClient();
        recoveredClient.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlocksContent(recoveredClient.ReadBlocks(range)));
    }

    Y_UNIT_TEST(ShouldRecoverOverlappingZeroRequestsOnReboot)
    {
        auto config = DefaultConfig();
        config.SetZeroRequestBatchingEnabled(true);
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();
        auto client = testEnv.GetFreshBlocksWriterClient();
        client.WaitReady();

        const auto writtenRange = TBlockRange32::WithLength(0, 12);
        client.WriteBlocks(writtenRange, 'x');
        partition.Flush();
        const TVector<TBlockRange32> ranges = {
            TBlockRange32::WithLength(1, 2),
            TBlockRange32::MakeOneBlock(5),
            TBlockRange32::WithLength(8, 3),
            TBlockRange32::WithLength(2, 4)};
        for (const auto& range: ranges) {
            client.SendZeroBlocksRequest(range);
        }
        for (size_t i = 0; i < ranges.size(); ++i) {
            const auto response = client.RecvZeroBlocksResponse();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
        }
        client.Drain();
        const auto stats = partition.StatPartition()->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(8, stats.GetFreshBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1, stats.GetFreshBlobsCount());
        const TString expected = GetBlockContent('x') + GetBlocksContent(0, 5) +
                                 GetBlocksContent('x', 2) +
                                 GetBlocksContent(0, 3) + GetBlockContent('x');
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            GetBlocksContent(client.ReadBlocks(writtenRange)));

        partition.RebootTablet();
        partition.WaitReady();
        auto recovered = testEnv.GetFreshBlocksWriterClient();
        recovered.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            GetBlocksContent(recovered.ReadBlocks(writtenRange)));
    }

    Y_UNIT_TEST(ShouldSupportFreshZeroRequests)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvService::EvWriteBlocksRequest)
                {
                    UNIT_ASSERT_VALUES_UNEQUAL(
                        testEnv.PartitionActorId,
                        event->GetRecipientRewrite());
                }
                return false;
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');
        fbwClient.WriteBlocks(1, '1');
        fbwClient.WriteBlocks(2, '2');

        fbwClient.ZeroBlocks(0);
        {
            TStringBuilder expectedContent;
            expectedContent << GetBlockContent('\0') << GetBlockContent('1')
                            << GetBlockContent('2');

            UNIT_ASSERT_VALUES_EQUAL(
                expectedContent,
                GetBlocksContent(
                    fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 3))));
        }

        fbwClient.ZeroBlocks(1);
        {
            TStringBuilder expectedContent;
            expectedContent << GetBlockContent('\0') << GetBlockContent('\0')
                            << GetBlockContent('2');

            UNIT_ASSERT_VALUES_EQUAL(
                expectedContent,
                GetBlocksContent(
                    fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 3))));
        }

        fbwClient.ZeroBlocks(2);
        {
            UNIT_ASSERT_VALUES_EQUAL(
                TString{},
                GetBlocksContent(
                    fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 3))));
        }
    }

    Y_UNIT_TEST(ShouldFlushFreshBlocksWriterBlobsByAge)
    {
        auto config = DefaultConfig();
        config.SetFreshBlobAgeFlushThresholdSSD(60000);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();
        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();
        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(1), 1);
        runtime.AdvanceCurrentTime(TDuration::Seconds(61));
        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(1), 2);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            partition.StatPartition()->Record.GetStats().GetFreshBlocksCount());

        runtime.AdvanceCurrentTime(TDuration::Seconds(61));
        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
        runtime.DispatchEvents({}, TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            partition.StatPartition()->Record.GetStats().GetFreshBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlocksContent(
                fbwClient.ReadBlocks(TBlockRange32::MakeOneBlock(1))));

        fbwClient.ZeroBlocks(2);
        runtime.AdvanceCurrentTime(TDuration::Seconds(61));
        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
        runtime.DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            partition.StatPartition()->Record.GetStats().GetFreshBlocksCount());
    }

    Y_UNIT_TEST(ShouldRejectSmallWritesAfterReachingFreshByteCountHardLimit)
    {
        auto config = DefaultConfig();
        config.SetFreshBlocksWriterEnabled(true);
        config.SetFreshByteCountHardLimitSSD(8_KB);
        config.SetFlushThresholdSSD(4_MB);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        ui64 addFreshBlocksCount = 0;

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);

                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksResponse)
                {
                    ++addFreshBlocksCount;
                }
                return false;
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);
        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);

        fbwClient.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(0), 1);
        auto response = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(
            HasProtoFlag(response->GetError().GetFlags(), NProto::EF_SILENT));

        UNIT_ASSERT_VALUES_EQUAL(2, addFreshBlocksCount);

        partition.Flush();

        fbwClient.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(0), 1);
        response = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(
        ShouldRejectSmallWritesAndZerosAfterReachingFreshLogicalBlocksByteCountHardLimit)
    {
        auto config = DefaultConfig();
        config.SetFreshBlocksWriterEnabled(true);
        config.SetFreshLogicalBlocksByteCountHardLimit(8_KB);
        config.SetFlushThresholdSSD(4_MB);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);
        // The previous write becomes garbage and should not be accounted in
        // the unflushed fresh bytes count.
        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(0), 2);
        // Zero block should be accounted in the unflushed fresh bytes count.
        fbwClient.ZeroBlocks(TBlockRange32::MakeOneBlock(1));

        fbwClient.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(2), 1);
        auto writeResponse = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            writeResponse->GetStatus(),
            writeResponse->GetErrorReason());
        UNIT_ASSERT(HasProtoFlag(
            writeResponse->GetError().GetFlags(),
            NProto::EF_SILENT));
        UNIT_ASSERT_STRING_CONTAINS(
            writeResponse->GetErrorReason(),
            "FreshLogicalBlocksByteCountHardLimit");

        fbwClient.SendZeroBlocksRequest(3);
        auto zeroResponse = fbwClient.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            zeroResponse->GetStatus(),
            zeroResponse->GetErrorReason());
        UNIT_ASSERT(HasProtoFlag(
            zeroResponse->GetError().GetFlags(),
            NProto::EF_SILENT));
        UNIT_ASSERT_STRING_CONTAINS(
            writeResponse->GetErrorReason(),
            "FreshLogicalBlocksByteCountHardLimit");

        partition.Flush();

        fbwClient.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(2), 1);
        writeResponse = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            writeResponse->GetStatus(),
            writeResponse->GetErrorReason());

        fbwClient.SendZeroBlocksRequest(3);
        zeroResponse = fbwClient.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            zeroResponse->GetStatus(),
            zeroResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldCorrectlyUpdateSharedCountersWhenFlushIsConcurrentWithFreshBlocksWriterStart)
    {
        auto config = DefaultConfig();
        config.SetFreshByteCountHardLimitSSD(0);
        config.SetFreshLogicalBlocksByteCountHardLimit(DefaultBlockSize);
        config.SetFlushThresholdSSD(4_MB);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();
        fbwClient.WriteBlocks(0, '1');

        std::unique_ptr<IEventHandle> waitReadyResponse;
        std::unique_ptr<IEventHandle> addBlobsResponse;
        bool seenWaitReadyResponse = false;
        bool seenAddBlobsResponse = false;
        TPartitionThreadSafeStatePtr sharedState;
        bool flushCompleted = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (!seenWaitReadyResponse &&
                    event->GetTypeRewrite() ==
                        TEvPartition::EvWaitReadyResponse &&
                    event->Sender == testEnv.PartitionActorId &&
                    event->GetRecipientRewrite() ==
                        testEnv.FreshBlocksWriterActorId)
                {
                    seenWaitReadyResponse = true;
                    waitReadyResponse.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                if (!seenAddBlobsResponse &&
                    event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvAddBlobsResponse &&
                    event->Sender == testEnv.PartitionActorId)
                {
                    seenAddBlobsResponse = true;
                    addBlobsResponse.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvGetFreshChannelsInfoResponse &&
                    event->Sender == testEnv.PartitionActorId &&
                    event->GetRecipientRewrite() ==
                        testEnv.FreshBlocksWriterActorId)
                {
                    const auto* msg = event->Get<
                        TEvPartitionCommonPrivate::TEvGetFreshChannelsInfoResponse>();
                    sharedState = msg->SharedState;
                }
                flushCompleted |= event->GetTypeRewrite() ==
                                  TEvPartitionPrivate::EvFlushCompleted;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // Will automatically start flush on partition tablet restart.
        partition.KillTablet();
        partition.ReconnectPipe();

        TDispatchOptions dispatchOptions;
        dispatchOptions.CustomFinalCondition = [&]()
        {
            return waitReadyResponse && addBlobsResponse;
        };
        runtime.DispatchEvents(dispatchOptions, 10ms);

        UNIT_ASSERT(waitReadyResponse);
        UNIT_ASSERT(addBlobsResponse);
        UNIT_ASSERT(!flushCompleted);

        runtime.SendAsync(waitReadyResponse.release());

        dispatchOptions.CustomFinalCondition = [&]()
        {
            return bool(sharedState);
        };
        runtime.DispatchEvents(dispatchOptions, 10ms);

        UNIT_ASSERT(sharedState);
        // AddBlobs has removed the block from partition state, but the shared
        // counters must retain it until HandleFlushCompleted runs.
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            sharedState->UnflushedFreshBlocksCount.load());
        UNIT_ASSERT(sharedState->UnflushedFreshBlobByteCount.load() > 0);
        UNIT_ASSERT(!flushCompleted);

        runtime.SendAsync(addBlobsResponse.release());

        dispatchOptions.CustomFinalCondition = [&]()
        {
            return flushCompleted;
        };
        runtime.DispatchEvents(dispatchOptions, 10ms);

        UNIT_ASSERT(flushCompleted);

        // Wait for the partition to process the observed FlushCompleted event.
        partition.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            sharedState->UnflushedFreshBlocksCount.load());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            sharedState->UnflushedFreshBlobByteCount.load());

        auto newFbwClient = testEnv.GetFreshBlocksWriterClient();
        newFbwClient.WaitReady();

        newFbwClient.SendWriteBlocksRequest(1, '2');
        auto response = newFbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        newFbwClient.SendWriteBlocksRequest(2, '3');
        response = newFbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            "FreshLogicalBlocksByteCountHardLimit");
    }

    Y_UNIT_TEST(ShouldNotTrimInProgressWrites)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();

        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');

        ui64 addFreshBlocksCommitId = 0;
        std::unique_ptr<IEventHandle> stolenAddFreshBlocksRequest;

        bool seenFlushCompleted = false;
        bool seenTrimCompleted = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksRequest)
                {
                    auto* ev = event->Get<TEvPartitionCommonPrivate::TEvAddFreshBlocksRequest>();
                    addFreshBlocksCommitId = ev->CommitId;

                    stolenAddFreshBlocksRequest.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                if (event->GetTypeRewrite() == TEvBlobStorage::EvCollectGarbage)
                {
                    auto* ev = event->Get<TEvBlobStorage::TEvCollectGarbage>();

                    auto trimFreshLogToCommitId =
                        MakeCommitId(ev->CollectGeneration, ev->CollectStep);
                    UNIT_ASSERT(
                        trimFreshLogToCommitId < addFreshBlocksCommitId);
                }

                seenFlushCompleted |= event->GetTypeRewrite() ==
                                      TEvPartitionPrivate::EvFlushCompleted;

                seenTrimCompleted |=
                    event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvTrimFreshLogCompleted;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        fbwClient.WriteBlocks(1, '1');

        UNIT_ASSERT(stolenAddFreshBlocksRequest);

        {
            partition.SendFlushRequest();

            TDispatchOptions dispatchOptions;
            dispatchOptions.CustomFinalCondition = [&]()
            {
                return seenFlushCompleted;
            };

            runtime.DispatchEvents(dispatchOptions, 10ms);
        }

        {
            partition.SendTrimFreshLogRequest();

            TDispatchOptions dispatchOptions;
            dispatchOptions.CustomFinalCondition = [&]()
            {
                return seenTrimCompleted;
            };

            runtime.DispatchEvents(dispatchOptions, 10ms);
        }

        runtime.Send(stolenAddFreshBlocksRequest.release());

        auto actualContent = GetBlocksContent(
            fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 2)));

        TStringBuilder expectedContent;
        expectedContent << GetBlockContent('0') << GetBlockContent('1');

        UNIT_ASSERT_EQUAL(expectedContent, actualContent);
    }

    Y_UNIT_TEST(ShouldWaitForFreshWritesBeforeFlush)
    {
        auto config = DefaultConfig();
        config.SetWaitForFreshWritesBeforeFlushEnabled(true);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');

        std::unique_ptr<IEventHandle> addFreshBlocksRequest;
        bool interceptAddFreshBlocksRequest = true;
        bool flushCompleted = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvAddFreshBlocksRequest &&
                    interceptAddFreshBlocksRequest)
                {
                    addFreshBlocksRequest.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                flushCompleted |= event->GetTypeRewrite() ==
                                  TEvPartitionPrivate::EvFlushCompleted;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        fbwClient.WriteBlocks(1, '1');
        UNIT_ASSERT(addFreshBlocksRequest);
        interceptAddFreshBlocksRequest = false;

        partition.SendFlushRequest();
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT(!flushCompleted);

        runtime.SendAsync(addFreshBlocksRequest.release());
        partition.RecvFlushResponse();
        UNIT_ASSERT(flushCompleted);
    }

    Y_UNIT_TEST(ShouldNotLoseInFlightWritesOnReboot)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        std::unique_ptr<IEventHandle> stolenPutRequest;
        bool stealPutRequest = true;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvPut &&
                    !stolenPutRequest && stealPutRequest)
                {
                    stolenPutRequest.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        fbwClient.SendWriteBlocksRequest(0, '1');
        runtime.DispatchEvents({}, 10ms);

        fbwClient.WriteBlocks(1, '2');

        partition.Flush();

        fbwClient.WriteBlocks(2, '3');

        partition.Flush();

        stealPutRequest = false;
        runtime.SendAsync(stolenPutRequest.release());

        auto response = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        partition.KillTablet();
        partition.ReconnectPipe();
        partition.WaitReady();

        auto newFbwClient = testEnv.GetFreshBlocksWriterClient();
        newFbwClient.WaitReady();

        auto actualContent = GetBlocksContent(
            newFbwClient.ReadBlocks(TBlockRange32::WithLength(0, 3)));
        UNIT_ASSERT_VALUES_EQUAL(
            TStringBuilder() << GetBlockContent('1') << GetBlockContent('2')
                             << GetBlockContent('3'),
            actualContent);
    }

    Y_UNIT_TEST(ShouldWaitForAddFreshBlocksBeforeCompaction)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();

        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');

        partition.Flush();

        std::unique_ptr<IEventHandle> stolenAddFreshBlocksRequest;

        bool executeTransactionEventObserved = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvAddFreshBlocksRequest)
                {
                    stolenAddFreshBlocksRequest.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                executeTransactionEventObserved |=
                    event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvExecuteTransactions;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        fbwClient.WriteBlocks(1, '1');

        UNIT_ASSERT(stolenAddFreshBlocksRequest);

        UNIT_ASSERT(!executeTransactionEventObserved);

        partition.SendCompactionRequest();

        runtime.DispatchEvents({}, 10ms);

        UNIT_ASSERT(!executeTransactionEventObserved);

        runtime.Send(stolenAddFreshBlocksRequest.release());

        auto resp = partition.RecvCompactionResponse();
        UNIT_ASSERT_C(
            !HasError(resp->GetError()),
            FormatError(resp->GetError()));

        UNIT_ASSERT(executeTransactionEventObserved);

        auto actualContent = GetBlocksContent(
            fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 2)));

        TStringBuilder expectedContent;
        expectedContent << GetBlockContent('0') << GetBlockContent('1');

        UNIT_ASSERT_EQUAL(expectedContent, actualContent);
    }

    Y_UNIT_TEST(ShouldWaitForAddFreshBlocksBeforeCheckpointCreation)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();

        fbwClient.WaitReady();

        fbwClient.WriteBlocks(0, '0');

        partition.Flush();

        std::unique_ptr<IEventHandle> stolenAddFreshBlocksRequest;

        bool grabAddFreshBlocksRequest = false;
        bool executeTransactionEventObserved = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvAddFreshBlocksRequest &&
                    grabAddFreshBlocksRequest)
                {
                    stolenAddFreshBlocksRequest.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                executeTransactionEventObserved |=
                    event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvExecuteTransactions;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        grabAddFreshBlocksRequest = true;
        fbwClient.WriteBlocks(1, '1');
        grabAddFreshBlocksRequest = false;

        UNIT_ASSERT(stolenAddFreshBlocksRequest);
        UNIT_ASSERT(!executeTransactionEventObserved);

        partition.SendCreateCheckpointRequest("ch1");
        runtime.DispatchEvents({}, 10ms);

        fbwClient.WriteBlocks(2, '2');

        UNIT_ASSERT(!executeTransactionEventObserved);

        // Check that checkpoint is not created yet
        fbwClient.SendReadBlocksRequest(1, "ch1");
        auto response = fbwClient.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response->GetError().GetCode());

        runtime.Send(stolenAddFreshBlocksRequest.release());

        auto resp = partition.RecvCreateCheckpointResponse();
        UNIT_ASSERT_C(
            !HasError(resp->GetError()),
            FormatError(resp->GetError()));
        UNIT_ASSERT(executeTransactionEventObserved);

        auto actualContent = GetBlocksContent(
            fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 3), "ch1"));

        TStringBuilder expectedContent;
        expectedContent << GetBlockContent('0') << GetBlockContent('1')
                        << GetBlockContent('\0');

        UNIT_ASSERT_VALUES_EQUAL(expectedContent, actualContent);

        actualContent = GetBlocksContent(
            fbwClient.ReadBlocks(TBlockRange32::WithLength(0, 3)));

        expectedContent.clear();
        expectedContent << GetBlockContent('0') << GetBlockContent('1')
                        << GetBlockContent('2');

        UNIT_ASSERT_VALUES_EQUAL(expectedContent, actualContent);
    }

    Y_UNIT_TEST(ShouldKeepFreshVersionsBetweenCheckpoints)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(1, '1');
        partition.CreateCheckpoint("c1");
        fbwClient.WriteBlocks(1, '2');
        partition.CreateCheckpoint("c2");
        fbwClient.WriteBlocks(1, '3');

        auto check = [&](TFreshBlocksWriterClient& client)
        {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('1'),
                GetBlocksContent(
                    client.ReadBlocks(TBlockRange32::MakeOneBlock(1), "c1")));
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('2'),
                GetBlocksContent(
                    client.ReadBlocks(TBlockRange32::MakeOneBlock(1), "c2")));
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('3'),
                GetBlocksContent(
                    client.ReadBlocks(TBlockRange32::MakeOneBlock(1))));
        };

        check(fbwClient);

        partition.KillTablet();
        partition.ReconnectPipe();
        partition.WaitReady();

        auto newFbwClient = testEnv.GetFreshBlocksWriterClient();
        newFbwClient.WaitReady();

        check(newFbwClient);
    }

    Y_UNIT_TEST(ShouldTrimFreshLogWithoutFlushWhenOverwritesKillBlobs)
    {
        constexpr ui32 RegionSize = 4;
        constexpr ui32 WriteCount = 200;

        auto config = DefaultConfig();
        config.SetFreshBlobCountFlushThresholdSSD(20);
        // Writes are rejected unless trims free the writer's byte count.
        config.SetFreshByteCountHardLimitSSD(64_KB);
        config.SetFreshDeadBlobByteCountTrimThresholdSSD(3 * DefaultBlockSize);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        TFreshLogTrimObserver trims;
        runtime.SetObserverFunc(trims.Observer());

        auto fill = [](ui32 i)
        {
            return static_cast<char>('a' + i % 26);
        };

        for (ui32 i = 0; i < WriteCount; ++i) {
            fbwClient.WriteBlocks(i % RegionSize, fill(i));
        }
        runtime.DispatchEvents({}, 100ms);

        UNIT_ASSERT_VALUES_EQUAL(0, trims.FlushesCompleted);
        UNIT_ASSERT_VALUES_EQUAL(0, trims.TrimsFailed);
        UNIT_ASSERT_GT(trims.TrimsCompleted, 10);

        auto check = [&](TFreshBlocksWriterClient& client)
        {
            for (ui32 i = WriteCount - RegionSize; i < WriteCount; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    GetBlockContent(fill(i)),
                    GetBlocksContent(client.ReadBlocks(
                        TBlockRange32::MakeOneBlock(i % RegionSize))));
            }
        };

        check(fbwClient);

        partition.KillTablet();
        partition.ReconnectPipe();
        partition.WaitReady();

        auto newFbwClient = testEnv.GetFreshBlocksWriterClient();
        newFbwClient.WaitReady();

        check(newFbwClient);
    }

    Y_UNIT_TEST(ShouldTrimFreshLogSelectivelyBehindLiveBlob)
    {
        constexpr ui32 RegionSize = 4;
        constexpr ui32 WriteCount = 200;

        auto config = DefaultConfig();
        config.SetFreshBlobCountFlushThresholdSSD(20);
        config.SetFreshByteCountHardLimitSSD(64_KB);
        config.SetFreshDeadBlobByteCountTrimThresholdSSD(3 * DefaultBlockSize);
        config.SetFreshSelectiveTrimEnabledSSD(true);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        TFreshLogTrimObserver trims;
        runtime.SetEventFilter(trims.Filter());

        auto fill = [](ui32 i)
        {
            return static_cast<char>('a' + i % 26);
        };

        // The pin holds OrdinaryTrimToCommitId below every other blob.
        fbwClient.WriteBlocks(100, 'p');
        for (ui32 i = 0; i < WriteCount; ++i) {
            fbwClient.WriteBlocks(i % RegionSize, fill(i));
        }
        runtime.DispatchEvents({}, 100ms);

        UNIT_ASSERT_VALUES_EQUAL(0, trims.FlushesCompleted);
        UNIT_ASSERT_GT(trims.SoftCollectRequestsSent, 10);
        UNIT_ASSERT(trims.Kept.contains(trims.FreshBlobCommitIds[0]));
        UNIT_ASSERT_LT(GetFreshBlobsCount(partition), 20);

        auto check = [&](TFreshBlocksWriterClient& client)
        {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('p'),
                GetBlocksContent(
                    client.ReadBlocks(TBlockRange32::MakeOneBlock(100))));
            for (ui32 i = WriteCount - RegionSize; i < WriteCount; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    GetBlockContent(fill(i)),
                    GetBlocksContent(client.ReadBlocks(
                        TBlockRange32::MakeOneBlock(i % RegionSize))));
            }
        };

        check(fbwClient);

        partition.KillTablet();
        partition.ReconnectPipe();
        partition.WaitReady();

        auto newFbwClient = testEnv.GetFreshBlocksWriterClient();
        newFbwClient.WaitReady();

        check(newFbwClient);
    }

    Y_UNIT_TEST(ShouldNotPassInFlightFreshWriteWithSoftBarrier)
    {
        auto config = DefaultConfig();
        config.SetFreshDeadBlobByteCountTrimThresholdSSD(3 * DefaultBlockSize);
        config.SetFreshSelectiveTrimEnabledSSD(true);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        TFreshLogTrimObserver trims;
        bool holdPut = false;
        std::unique_ptr<IEventHandle> heldPut;
        ui64 heldCommitId = 0;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                trims.OnEvent(*event);

                if (holdPut &&
                    event->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    auto* msg = event->Get<TEvBlobStorage::TEvPut>();
                    if (TFreshLogTrimObserver::IsFreshChannel(
                            msg->Id.Channel()))
                    {
                        holdPut = false;
                        heldCommitId = MakeCommitId(
                            msg->Id.Generation(),
                            msg->Id.Step());
                        heldPut.reset(event.Release());
                        return true;
                    }
                }
                return false;
            });

        fbwClient.WriteBlocks(1, 'a');

        holdPut = true;
        fbwClient.SendWriteBlocksRequest(50, 'x');
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT(heldPut);

        // The dead blobs above OrdinaryTrimToCommitId reach the threshold, but
        // they are above SelectiveTrimToCommitId too, so no soft barrier passes
        // the write in flight.
        for (char c = 'b'; c <= 'e'; ++c) {
            fbwClient.WriteBlocks(1, c);
        }
        runtime.DispatchEvents({}, 100ms);
        UNIT_ASSERT_VALUES_EQUAL(0, trims.SoftCollectRequestsSent);

        runtime.Send(heldPut.release());
        auto response = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        // Once the write is added, the soft barrier passes it with a Keep
        // flag.
        for (char c = 'f'; c <= 'h'; ++c) {
            fbwClient.WriteBlocks(1, c);
        }
        runtime.DispatchEvents({}, 100ms);
        UNIT_ASSERT_GT(trims.MaxSelectiveTrimToCommitId, heldCommitId);
        UNIT_ASSERT(trims.Kept.contains(heldCommitId));

        auto check = [&](TFreshBlocksWriterClient& client)
        {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('x'),
                GetBlocksContent(
                    client.ReadBlocks(TBlockRange32::MakeOneBlock(50))));
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('h'),
                GetBlocksContent(
                    client.ReadBlocks(TBlockRange32::MakeOneBlock(1))));
        };

        check(fbwClient);

        partition.KillTablet();
        partition.ReconnectPipe();
        partition.WaitReady();

        auto newFbwClient = testEnv.GetFreshBlocksWriterClient();
        newFbwClient.WaitReady();

        check(newFbwClient);
    }

    Y_UNIT_TEST(ShouldRejectWriteRequestsIfDataChannelsAreYellow)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        THashMap<ui64, NKikimr::TStorageStatusFlags>
            channelToStorageStatusFlags;

        ui32 ssflags = ui32(
            NKikimrBlobStorage::StatusDiskSpaceYellowStop |
            NKikimrBlobStorage::StatusDiskSpaceLightYellowMove);

        ui32 ssflagsToCheck = ui32(
            NKikimrBlobStorage::StatusDiskSpaceYellowStop |
            NKikimrBlobStorage::StatusDiskSpaceLightYellowMove |
            NKikimrBlobStorage::StatusIsValid);

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvPartitionCommonPrivate::EvProcessStorageStatusFlags) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        testEnv.PartitionActorId,
                        event->GetRecipientRewrite());

                    auto* ev = event->Get<TEvPartitionCommonPrivate::
                                              TEvProcessStorageStatusFlags>();
                    channelToStorageStatusFlags[ev->Channel] = ev->Flags;
                }

                return StorageStateChanger(ssflags)(event);
            });

        fbwClient.WriteBlocks(TBlockRange32::WithLength(0, 1));

        UNIT_ASSERT_VALUES_EQUAL(ssflagsToCheck, channelToStorageStatusFlags[4]);

        // received yellow stop flags only for first fresh channel, we can send
        // write requests to second fresh channel
        fbwClient.WriteBlocks(TBlockRange32::WithLength(0, 1));

        UNIT_ASSERT_VALUES_EQUAL(ssflagsToCheck, channelToStorageStatusFlags[5]);

        // received yellow stop flags for all fresh channels
        {
            fbwClient.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1));
            auto response = fbwClient.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyTrackYellowChannelsInBackground)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        // one data channel yellow => ok
        {
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({
                        testEnv.GetGroupIds()[2],
                    }),
                    TVector<ui32>({
                        testEnv.GetGroupIds()[2],
                    }),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({}, 10ms);

        {
            fbwClient.SendWriteBlocksRequest(1);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        // all channels yellow => failure
        {
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({
                        testEnv.GetGroupIds()[1],
                        testEnv.GetGroupIds()[2],
                    }),
                    TVector<ui32>({
                        testEnv.GetGroupIds()[1],
                        testEnv.GetGroupIds()[2],
                    }),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({}, 10ms);

        {
            fbwClient.SendWriteBlocksRequest(1);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        // channels returned to non-yellow state => ok
        {
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>(),
                    TVector<ui32>(),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({}, 10ms);

        {
            fbwClient.SendWriteBlocksRequest(1);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        // TODO: the state may be neither yellow nor green (e.g. orange)
    }

    Y_UNIT_TEST(ShouldAskPartitionToReassignChannels)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        bool askPartitionToReassignWasObserved = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvReassignChannelsIfNeeded)
                {
                    askPartitionToReassignWasObserved = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        {
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({
                        testEnv.GetGroupIds()[1],
                        testEnv.GetGroupIds()[2],
                    }),
                    TVector<ui32>({
                        testEnv.GetGroupIds()[1],
                        testEnv.GetGroupIds()[2],
                    }),
                    TVector<ui32>());
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({}, 10ms);

        {
            fbwClient.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1));
            auto response = fbwClient.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        UNIT_ASSERT(askPartitionToReassignWasObserved);
        askPartitionToReassignWasObserved = false;

        {
            fbwClient.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1));
            auto response = fbwClient.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        UNIT_ASSERT(askPartitionToReassignWasObserved);
    }

    Y_UNIT_TEST(ShouldDrain)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        std::unique_ptr<IEventHandle> writeBlobRequestForFBW;
        std::unique_ptr<IEventHandle> writeBlobRequestForPartition;

        bool interceptWriteBlobRequest = false;

        bool drainResponseObserved = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvWriteBlobRequest &&
                    interceptWriteBlobRequest)
                {
                    if (event->GetRecipientRewrite() ==
                        testEnv.FreshBlocksWriterActorId)
                    {
                        writeBlobRequestForFBW.reset(event.Release());
                    } else if (
                        event->GetRecipientRewrite() ==
                        testEnv.PartitionActorId)
                    {
                        writeBlobRequestForPartition.reset(event.Release());
                    } else {
                        UNIT_ASSERT(false);
                    }

                    return TTestActorRuntime::EEventAction::DROP;
                } else if (
                    event->GetTypeRewrite() == TEvPartition::EvDrainResponse)
                {
                    drainResponseObserved = true;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto doTest = [&](bool fbwCompletedFirst)
        {
            // request processed by fbw
            fbwClient.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1));

            // request processed by partition
            fbwClient.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1024));

            fbwClient.SendDrainRequest();

            interceptWriteBlobRequest = true;

            runtime.DispatchEvents({}, 10ms);

            interceptWriteBlobRequest = false;

            UNIT_ASSERT(writeBlobRequestForFBW);
            UNIT_ASSERT(writeBlobRequestForPartition);
            UNIT_ASSERT(!drainResponseObserved);

            auto& firstEventToSend = fbwCompletedFirst
                                         ? writeBlobRequestForFBW
                                         : writeBlobRequestForPartition;
            auto& secondEventToSend = fbwCompletedFirst
                                          ? writeBlobRequestForPartition
                                          : writeBlobRequestForFBW;

            runtime.SendAsync(firstEventToSend.release());

            fbwClient.RecvWriteBlocksResponse();

            UNIT_ASSERT(!drainResponseObserved);

            runtime.SendAsync(secondEventToSend.release());

            fbwClient.RecvWriteBlocksResponse();

            UNIT_ASSERT(drainResponseObserved);
            fbwClient.RecvDrainResponse();

            drainResponseObserved = false;
            writeBlobRequestForFBW.reset();
            writeBlobRequestForPartition.reset();
        };

        doTest(true);
        doTest(false);
    }

    Y_UNIT_TEST(ShouldDrainWhenFreshByteCountHardLimitExceeded)
    {
        auto config = DefaultConfig();
        config.SetFreshBlocksWriterEnabled(true);
        config.SetFreshByteCountHardLimitSSD(8_KB);
        config.SetFlushThresholdSSD(4_MB);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);
        fbwClient.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);

        fbwClient.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(0), 1);
        auto response = fbwClient.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(
            HasProtoFlag(response->GetError().GetFlags(), NProto::EF_SILENT));

        fbwClient.SendZeroBlocksRequest(1);
        const auto zeroResponse = fbwClient.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            zeroResponse->GetStatus(),
            zeroResponse->GetErrorReason());

        fbwClient.Drain();
    }

    Y_UNIT_TEST(ShouldDrainQueuedZeroRequests)
    {
        for (const bool rejectRequests: {false, true}) {
            auto config = DefaultConfig();
            config.SetZeroRequestBatchingEnabled(true);
            config.SetFreshLogicalBlocksByteCountHardLimit(
                rejectRequests ? 4_KB : 0);

            TMyTestEnv testEnv;
            InitTestActorRuntime(testEnv, config);
            auto& runtime = testEnv.GetRuntime();

            TPartitionThreadSafeStatePtr sharedState;
            auto observer = runtime.AddObserver<
                TEvPartitionCommonPrivate::TEvGetFreshChannelsInfoResponse>(
                [&](const auto& event)
                { sharedState = event->Get()->SharedState; });

            auto partition = testEnv.GetPartitionClient();
            partition.WaitReady();
            auto fbwClient = testEnv.GetFreshBlocksWriterClient();
            fbwClient.WaitReady();
            UNIT_ASSERT(sharedState);
            if (rejectRequests) {
                fbwClient.WriteBlocks(20, 'x');
            }

            bool holdQueue = true;
            bool drainResponseObserved = false;
            std::unique_ptr<IEventHandle> processQueue;
            runtime.SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    if (holdQueue &&
                        event->GetTypeRewrite() ==
                            TEvPartitionPrivate::EvProcessWriteQueue)
                    {
                        holdQueue = false;
                        processQueue.reset(event.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    drainResponseObserved |= event->GetTypeRewrite() ==
                                             TEvPartition::EvDrainResponse;
                    return TTestActorRuntime::DefaultObserverFunc(event);
                });

            fbwClient.SendZeroBlocksRequest(0);
            fbwClient.SendZeroBlocksRequest(1);
            fbwClient.SendDrainRequest();
            runtime.DispatchEvents({}, 10ms);
            UNIT_ASSERT(processQueue);
            UNIT_ASSERT(!drainResponseObserved);
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                sharedState->WriteAndZeroRequestsInProgress.load());

            runtime.SendAsync(processQueue.release());
            for (ui32 i = 0; i < 2; ++i) {
                const auto response = fbwClient.RecvZeroBlocksResponse();
                UNIT_ASSERT_VALUES_EQUAL(
                    rejectRequests ? E_REJECTED : S_OK,
                    response->GetStatus());
            }
            const auto response = fbwClient.RecvDrainResponse();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                sharedState->WriteAndZeroRequestsInProgress.load());
            sharedState->PartCounters.Access(
                [&](const auto& counters)
                {
                    const auto& zeros = counters->RequestCounters.ZeroBlocks;
                    const ui64 expectedCount = rejectRequests ? 0 : 2;
                    UNIT_ASSERT_VALUES_EQUAL(expectedCount, zeros.Count);
                    ui64 histogramCount = 0;
                    for (const auto count: zeros.Total.Buckets) {
                        histogramCount += count;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(expectedCount, histogramCount);
                });
        }
    }

    Y_UNIT_TEST(ShouldCancelQueuedZeroRequestsOnShutdown)
    {
        auto config = DefaultConfig();
        config.SetZeroRequestBatchingEnabled(true);

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);
        auto& runtime = testEnv.GetRuntime();
        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();
        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        std::unique_ptr<IEventHandle> processQueue;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvProcessWriteQueue)
                {
                    processQueue.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        fbwClient.SendZeroBlocksRequest(0);
        fbwClient.SendZeroBlocksRequest(1);
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT(processQueue);

        fbwClient.Send(std::make_unique<TEvents::TEvPoisonPill>());
        for (ui32 i = 0; i < 2; ++i) {
            const auto response = fbwClient.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
            UNIT_ASSERT_STRING_CONTAINS(
                response->GetErrorReason(),
                "shutting down");
        }
    }

    Y_UNIT_TEST(ShouldDrainWhenHasZeroBlocksRequestsInProgress)
    {
        auto config = DefaultConfig();

        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv, config);

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();

        auto& runtime = testEnv.GetRuntime();

        bool interceptZeroBlocksCompleted = false;
        std::unique_ptr<IEventHandle> zeroBlocksCompletedEvent;
        bool drainResponseObserved = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvZeroFreshBlocksCompleted &&
                    interceptZeroBlocksCompleted)
                {
                    zeroBlocksCompletedEvent.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                drainResponseObserved |=
                    event->GetTypeRewrite() == TEvPartition::EvDrainResponse;

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        interceptZeroBlocksCompleted = true;
        fbwClient.ZeroBlocks(0);
        interceptZeroBlocksCompleted = false;

        fbwClient.SendDrainRequest();
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT(zeroBlocksCompletedEvent);
        UNIT_ASSERT(!drainResponseObserved);

        runtime.SendAsync(zeroBlocksCompletedEvent.release());

        fbwClient.RecvDrainResponse();
    }

    Y_UNIT_TEST(ShouldUpdateSharedCountersWhenTrimRemovesBlobsCapturedByFlush)
    {
        TMyTestEnv testEnv;
        InitTestActorRuntime(testEnv);
        auto& runtime = testEnv.GetRuntime();

        TVector<ui64> sizes;
        TPartitionThreadSafeStatePtr sharedState;
        bool holdAddBlobs = false;
        std::unique_ptr<IEventHandle> addBlobs;
        size_t flushedFreshBlobCount = 0;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvAddFreshBlocksRequest: {
                        using TRequest =
                            TEvPartitionCommonPrivate::TEvAddFreshBlocksRequest;
                        sizes.push_back(event->Get<TRequest>()->BlobSize);
                        break;
                    }
                    case TEvPartitionCommonPrivate::
                        EvGetFreshChannelsInfoResponse: {
                        using TResponse = TEvPartitionCommonPrivate::
                            TEvGetFreshChannelsInfoResponse;
                        sharedState = event->Get<TResponse>()->SharedState;
                        break;
                    }
                    case TEvPartitionPrivate::EvAddBlobsRequest: {
                        using TRequest =
                            TEvPartitionPrivate::TEvAddBlobsRequest;
                        const auto* msg = event->Get<TRequest>();
                        if (holdAddBlobs &&
                            msg->Mode == EAddBlobMode::ADD_FLUSH_RESULT)
                        {
                            holdAddBlobs = false;
                            addBlobs.reset(event.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvFlushCompleted: {
                        using TEvent = TEvPartitionPrivate::TEvFlushCompleted;
                        flushedFreshBlobCount =
                            event->Get<TEvent>()
                                ->FlushedFreshBlobCommitIds.size();
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto partition = testEnv.GetPartitionClient();
        partition.WaitReady();

        auto fbwClient = testEnv.GetFreshBlocksWriterClient();
        fbwClient.WaitReady();
        UNIT_ASSERT(sharedState);

        fbwClient.WriteBlocks(1, '1');
        fbwClient.WriteBlocks(1, '2');
        fbwClient.WriteBlocks(2, '3');
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT_VALUES_EQUAL(3, sizes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            sizes[0] + sizes[1] + sizes[2],
            sharedState->UnflushedFreshBlobByteCount.load());

        // The flush captures all three blobs, including the dead one.
        holdAddBlobs = true;
        partition.SendFlushRequest();
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT(addBlobs);

        // The trim removes the dead blob while the flush runs.
        UNIT_ASSERT_VALUES_EQUAL(S_OK, partition.TrimFreshLog()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            sizes[1] + sizes[2],
            sharedState->UnflushedFreshBlobByteCount.load());

        // The flush subtracts only the untrimmed blobs.
        runtime.Send(addBlobs.release());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            partition.RecvFlushResponse()->GetStatus());
        runtime.DispatchEvents({}, 10ms);
        UNIT_ASSERT_VALUES_EQUAL(3, flushedFreshBlobCount);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            sharedState->UnflushedFreshBlobByteCount.load());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            sharedState->UnflushedFreshBlocksCount.load());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            partition.StatPartition()->Record.GetStats().GetFreshBlobsCount());

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('2'),
            GetBlocksContent(
                fbwClient.ReadBlocks(TBlockRange32::MakeOneBlock(1))));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('3'),
            GetBlocksContent(
                fbwClient.ReadBlocks(TBlockRange32::MakeOneBlock(2))));
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
