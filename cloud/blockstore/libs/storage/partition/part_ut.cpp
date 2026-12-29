#include "part.h"

#include "part_events_private.h"
#include "part_ut.h"
#include "part_ut_overlay.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/storage/api/partition.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/stats_service.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/block_handler.h>
#include <cloud/blockstore/libs/storage/core/compaction_options.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/volume_model.h>
#include <cloud/blockstore/libs/storage/model/channel_data_kind.h>
#include <cloud/blockstore/libs/storage/partition/part.h>
#include <cloud/blockstore/libs/storage/partition/part_events_private.h>
#include <cloud/blockstore/libs/storage/partition_common/events_private.h>
#include <cloud/blockstore/libs/storage/partition_common/model/fresh_blob.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>
#include <cloud/blockstore/libs/storage/testlib/test_env.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>
#include <cloud/blockstore/libs/storage/testlib/ut_helpers.h>
#include <cloud/blockstore/public/api/protos/volume.pb.h>

// TODO: invalid reference
#include <cloud/blockstore/libs/storage/service/service_events_private.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>

#include <cloud/storage/core/libs/api/hive_proxy.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/common/sglist_test.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/tablet/blob_id.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <contrib/ydb/core/control/immediate_control_board_impl.h>
#include <contrib/ydb/core/testlib/basics/storage.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/bitmap.h>
#include <util/generic/size_literals.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;

using namespace NCloud::NStorage;

using namespace NLWTrace;

using namespace std::chrono_literals;

namespace {

using NOverlayTest::SetupOverlayPartition;
using NOverlayTest::TBlob;
using NOverlayTest::TEmpty;
using NOverlayTest::TFresh;
using NOverlayTest::TPartitionContent;
using NOverlayTest::TPartitionWithRuntime;

////////////////////////////////////////////////////////////////////////////////

#define BLOCKSTORE_PARTITION_REQUESTS_MON(xxx, ...)                            \
    xxx(RemoteHttpInfo,         __VA_ARGS__)                                   \
// BLOCKSTORE_PARTITION_REQUESTS_MON

////////////////////////////////////////////////////////////////////////////////

const TActorId VolumeActorId(0, "VVV");

bool IsTidyUpCompleted(const IEventHandle& event)
{
    return event.GetTypeRewrite() == TEvPartition::EvTidyUpCompleted;
}

struct TTidyUpTestEnv
{
    const std::shared_ptr<bool> TidyUpMode;
    std::unique_ptr<TTestActorRuntime> Runtime;

    explicit TTidyUpTestEnv(
        const NProto::TStorageServiceConfig& config,
        ui32 blockCount = 1024,
        TTestPartitionInfo partitionInfo = {},
        TControlBoard* controlBoard = nullptr, bool tidyUpMode = false)
        : TidyUpMode(std::make_shared<bool>(tidyUpMode))
    {
        partitionInfo.TidyUpPartitionMode = TidyUpMode;
        Runtime = PrepareTestActorRuntime(
            config,
            blockCount,
            {},
            partitionInfo,
            {},
            EStorageAccessMode::Default,
            {}, controlBoard);
    }

    void Reboot(TPartitionClient& partition, bool tidyUpMode = true)
    {
        *TidyUpMode = tidyUpMode;
        partition.RebootTablet();
        partition.WaitReady();
    }
};

void WriteBlocksWithBlockSize(
    TPartitionClient& partition,
    const TBlockRange32& writeRange,
    char fill,
    ui32 blockSize)
{
    const auto blockContent = GetBlockContent(fill, blockSize);

    auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
    request->Record.SetStartIndex(writeRange.Start);

    auto& buffers = *request->Record.MutableBlocks()->MutableBuffers();
    for (ui32 i = 0; i < writeRange.Size(); ++i) {
        *buffers.Add() = blockContent;
    }

    partition.SendToPipe(std::move(request));

    auto response = partition.RecvWriteBlocksResponse();
    UNIT_ASSERT_C(
        SUCCEEDED(response->GetStatus()),
        response->GetErrorReason());
}

void CheckRangesArePartition(
    TVector<TBlockRange32> ranges,
    const TBlockRange32& unionRange)
{
    UNIT_ASSERT(ranges.size() > 0);

    Sort(ranges, [](const auto& l, const auto& r) {
            return l.Start < r.Start;
        });

    const auto* prev = &ranges.front();
    UNIT_ASSERT_VALUES_EQUAL(unionRange.Start, prev->Start);

    for (size_t i = 1; i < ranges.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL_C(prev->End + 1, ranges[i].Start,
            "during iteration #" << i);
        prev = &ranges[i];
    }

    UNIT_ASSERT_VALUES_EQUAL(unionRange.End, ranges.back().End);
}

////////////////////////////////////////////////////////////////////////////////

class TDummyActor final
    : public TActor<TDummyActor>
{
public:
    TDummyActor()
        : TActor(&TThis::StateWork)
    {
    }

private:
    STFUNC(StateWork)
    {
        Y_UNUSED(ev);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TEventExecutionOrderFilter
{
public:
    TEventExecutionOrderFilter(
        TTestActorRuntimeBase& runtime,
        const TVector<std::pair<ui32, ui32>>& eventOrders)
        : Runtime(runtime)
    {
        for (const auto& [prerequisiteEvent, dependentEvent]: eventOrders) {
            EventDependencies[dependentEvent] = prerequisiteEvent;
            PrerequisiteEvents.insert(prerequisiteEvent);
        }
    }

    TTestActorRuntimeBase::TEventFilter operator()(
        TTestActorRuntimeBase::TEventFilter baseFilter = nullptr)
    {
        return [this, baseFilter](
                   TTestActorRuntimeBase& rt,
                   TAutoPtr<IEventHandle>& ev) -> bool
        {
            Y_ABORT_UNLESS(ev);

            TActorId recipient = ev->GetRecipientRewrite();
            ui32 eventType = ev->GetTypeRewrite();

            bool baseFilterResult = baseFilter ? baseFilter(rt, ev) : false;

            auto prerequisiteEventIt = EventDependencies.find(eventType);
            if (prerequisiteEventIt != EventDependencies.end()) {
                ui32 prerequisiteEvent = prerequisiteEventIt->second;
                auto& processedEventsByRecipient = ProcessedEvents[recipient];
                if (!processedEventsByRecipient.contains(prerequisiteEvent)) {
                    DelayedEvents[recipient][prerequisiteEvent] = std::move(ev);
                    return true;
                }
            }

            auto& delayedEventsByRecipient = DelayedEvents[recipient];
            auto delayedEventIt = delayedEventsByRecipient.find(eventType);
            if (delayedEventIt != delayedEventsByRecipient.end()) {
                TAutoPtr<IEventHandle> delayedEvent =
                    std::move(delayedEventIt->second);
                delayedEventsByRecipient.erase(delayedEventIt);

                // Remove the recipient from the map if there are no more
                // delayed events
                if (delayedEventsByRecipient.empty()) {
                    DelayedEvents.erase(recipient);
                }

                Runtime.Schedule(delayedEvent, TDuration::MilliSeconds(100));
            }

            if (PrerequisiteEvents.contains(eventType)) {
                ProcessedEvents[recipient].insert(eventType);
            }

            return baseFilterResult;
        };
    }

private:
    TTestActorRuntimeBase& Runtime;
    THashMap<ui32, ui32> EventDependencies;
    THashSet<ui32> PrerequisiteEvents;
    THashMap<TActorId, THashSet<ui32>> ProcessedEvents;
    // Map of delayed events by recipient and event type
    THashMap<TActorId, THashMap<ui32, TAutoPtr<IEventHandle>>> DelayedEvents;
};

////////////////////////////////////////////////////////////////////////////////

auto InitTestActorRuntime(
    TTestEnv& env,
    TTestActorRuntime& runtime,
    ui32 channelCount,
    ui32 tabletInfoChannelCount,  // usually should be equal to channelCount
    const NProto::TStorageServiceConfig& config = DefaultConfig())
{
    {
        env.CreateSubDomain("nbs");
        auto storageConfig = CreateTestStorageConfig(config);
        env.CreateBlockStoreNode(
            "nbs",
            storageConfig,
            CreateTestDiagnosticsConfig()
        );
    }

    const auto tabletId = NKikimr::MakeTabletID(1, HiveId, 1);
    std::unique_ptr<TTabletStorageInfo> x(new TTabletStorageInfo());

    x->TabletID = tabletId;
    x->TabletType = TTabletTypes::BlockStorePartition;
    auto& channels = x->Channels;
    channels.resize(tabletInfoChannelCount);

    for (ui64 channel = 0; channel < channels.size(); ++channel) {
        channels[channel].Channel = channel;
        channels[channel].Type =
            TBlobStorageGroupType(BootGroupErasure);
        channels[channel].History.resize(1);
        channels[channel].History[0].FromGeneration = 0;
        const auto gidx =
            channel > DataChannelOffset ? channel - DataChannelOffset : 0;
        channels[channel].History[0].GroupID = env.GetGroupIds()[gidx];
    }

    NPartition::InitTestActorRuntime(
        runtime,
        config,
        1024,
        channelCount,
        std::move(x));

    return tabletId;
}

////////////////////////////////////////////////////////////////////////////////

template <typename T>
void AssertEqual(const TVector<T>& l, const TVector<T>& r)
{
    UNIT_ASSERT_VALUES_EQUAL(l.size(), r.size());
    for (size_t i = 0; i < l.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(l[i], r[i]);
    }
}

////////////////////////////////////////////////////////////////////////////////

TDynBitMap GetBitMap(const TString& s)
{
    TDynBitMap mask;

    if (s) {
        mask.Reserve(s.size() * 8);
        Y_ABORT_UNLESS(
            mask.GetChunkCount() * sizeof(TDynBitMap::TChunk) == s.size());
        auto* dst = const_cast<TDynBitMap::TChunk*>(mask.GetChunks());
        memcpy(dst, s.data(), s.size());
    }

    return mask;
}

TDynBitMap GetUnencryptedBlockMask(
    const std::unique_ptr<TEvService::TEvReadBlocksResponse>& response)
{
    return GetBitMap(response->Record.GetUnencryptedBlockMask());
}

TDynBitMap GetUnencryptedBlockMask(
    const std::unique_ptr<TEvService::TEvReadBlocksLocalResponse>& response)
{
    return GetBitMap(response->Record.GetUnencryptedBlockMask());
}

TDynBitMap CreateBitmap(size_t size)
{
    TDynBitMap bitmap;
    bitmap.Reserve(size);
    bitmap.Set(0, size);
    return bitmap;
}

void MarkZeroedBlocks(TDynBitMap& bitmap, const TBlockRange32& range)
{
    if (range.End >= bitmap.Size()) {
        bitmap.Reserve(range.End);
    }
    bitmap.Set(range.Start, range.End + 1);
}

void MarkWrittenBlocks(TDynBitMap& bitmap, const TBlockRange32& range)
{
    if (range.End >= bitmap.Size()) {
        bitmap.Reserve(range.End);
    }
    bitmap.Reset(range.Start, range.End + 1);
}

////////////////////////////////////////////////////////////////////////////////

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

TTestActorRuntime::TEventObserver PartitionBatchWriteCollector(TTestActorRuntime& runtime, ui32 eventCount)
{
    bool dropProcessWriteQueue = true;
    ui32 cnt = 0;
    bool batchSeen = false;
    NActors::TActorId partActorId;
    return [=, &runtime] (TAutoPtr<IEventHandle>& event) mutable {
        switch (event->GetTypeRewrite()) {
            case TEvPartitionPrivate::EvProcessWriteQueue: {
                batchSeen = true;
                if (dropProcessWriteQueue) {
                    partActorId = event->Sender;
                    return TTestActorRuntime::EEventAction::DROP;
                }
                break;
            }
            case TEvService::EvWriteBlocksRequest: {
                if (++cnt == eventCount && batchSeen) {
                    dropProcessWriteQueue = false;
                    auto req =
                        std::make_unique<TEvPartitionPrivate::TEvProcessWriteQueue>();
                    runtime.Send(
                        new IEventHandle(
                            partActorId,
                            event->Sender,
                            req.release(),
                            0, // flags
                            0),
                        0);
                }
                break;
            }
        }
        return TTestActorRuntime::DefaultObserverFunc(event);
    };
}

////////////////////////////////////////////////////////////////////////////////

class TTestVolumeProxyActor final
    : public TActorBootstrapped<TTestVolumeProxyActor>
{
private:
    ui64 BaseTabletId;
    TString BaseDiskId;
    TString BaseDiskCheckpointId;
    TPartitionContent BasePartitionContent;
    ui32 BlockCount;
    ui32 BaseBlockSize;

public:
    TTestVolumeProxyActor(
        ui64 baseTabletId,
        const TString& baseDiskId,
        const TString& baseDiskCheckpointId,
        const TPartitionContent& basePartitionContent,
        ui32 blockCount,
        ui32 baseBlockSize = DefaultBlockSize);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void HandleDescribeBlocksRequest(
        const TEvVolume::TEvDescribeBlocksRequest::TPtr& ev,
        const TActorContext& ctx);

    void HandleGetUsedBlocksRequest(
        const TEvVolume::TEvGetUsedBlocksRequest::TPtr& ev,
        const TActorContext& ctx);

    void HandleGetChangedBlocksRequest(
        const TEvService::TEvGetChangedBlocksRequest::TPtr& ev,
        const TActorContext& ctx);

    void HandleKeepAliveRequest(
        const TEvVolumeProxy::TEvKeepAliveRequest::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TTestVolumeProxyActor::TTestVolumeProxyActor(
        ui64 baseTabletId,
        const TString& baseDiskId,
        const TString& baseDiskCheckpointId,
        const TPartitionContent& basePartitionContent,
        ui32 blockCount,
        ui32 baseBlockSize)
    : BaseTabletId(baseTabletId)
    , BaseDiskId(baseDiskId)
    , BaseDiskCheckpointId(baseDiskCheckpointId)
    , BasePartitionContent(std::move(basePartitionContent))
    , BlockCount(blockCount)
    , BaseBlockSize(baseBlockSize)
{}

void TTestVolumeProxyActor::Bootstrap(const TActorContext& ctx)
{
    Y_UNUSED(ctx);

    Become(&TThis::StateWork);
}

void TTestVolumeProxyActor::HandleDescribeBlocksRequest(
    const TEvVolume::TEvDescribeBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto& record = msg->Record;
    const auto& diskId = record.GetDiskId();
    const auto& checkpoint = record.GetCheckpointId();

    UNIT_ASSERT_VALUES_EQUAL(BaseDiskId, diskId);
    UNIT_ASSERT_VALUES_EQUAL(BaseDiskCheckpointId, checkpoint);

    auto response = std::make_unique<TEvVolume::TEvDescribeBlocksResponse>();
    auto blockIndex = 0;

    for (const auto& descr: BasePartitionContent) {
        if (std::holds_alternative<TBlob>(descr)) {
            const auto& blob = std::get<TBlob>(descr);
            auto& blobPiece = *response->Record.AddBlobPieces();
            NKikimr::TLogoBlobID blobId(
                BaseTabletId,
                blob.Generation,
                blob.Number,
                blob.Channel,
                BaseBlockSize * 0x100,
                0);
            LogoBlobIDFromLogoBlobID(
                blobId,
                blobPiece.MutableBlobId());

            blobPiece.MutableNotCompressedMarker();

            auto* range = blobPiece.AddRanges();
            range->SetBlobOffset(blob.Offset);
            range->SetBlockIndex(blockIndex);
            range->SetBlocksCount(blob.BlockCount);
            blockIndex += blob.BlockCount;
        } else if (std::holds_alternative<TFresh>(descr)) {
            const auto& fresh = std::get<TFresh>(descr);
            auto& freshBlockRange = *response->Record.AddFreshBlockRanges();
            freshBlockRange.SetStartIndex(blockIndex);
            freshBlockRange.SetBlocksCount(1);
            freshBlockRange.SetBlocksContent(
                TString(BaseBlockSize, char(fresh.Value)));
            ++blockIndex;
        } else {
            Y_ABORT_UNLESS(std::holds_alternative<TEmpty>(descr));
            ++blockIndex;
        }
    }

    ctx.Send(ev->Sender, response.release());
}

void TTestVolumeProxyActor::HandleGetUsedBlocksRequest(
    const TEvVolume::TEvGetUsedBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto& record = msg->Record;
    const auto& diskId = record.GetDiskId();

    UNIT_ASSERT_VALUES_EQUAL(BaseDiskId, diskId);

    auto response = std::make_unique<TEvVolume::TEvGetUsedBlocksResponse>();
    ui64 blockIndex = 0;

    TCompressedBitmap bitmap(BlockCount);

    for (const auto& descr: BasePartitionContent) {
        if (std::holds_alternative<TBlob>(descr)) {
            const auto& blob = std::get<TBlob>(descr);
            bitmap.Set(blockIndex, blockIndex + blob.BlockCount);
            blockIndex += blob.BlockCount;
        } else if (std::holds_alternative<TFresh>(descr)) {
            bitmap.Set(blockIndex, blockIndex + 1);
            ++blockIndex;
        } else {
            Y_ABORT_UNLESS(std::holds_alternative<TEmpty>(descr));
            ++blockIndex;
        }
    }

    auto serializer = bitmap.RangeSerializer(0, bitmap.Capacity());
    TCompressedBitmap::TSerializedChunk chunk;
    while (serializer.Next(&chunk)) {
        if (!TCompressedBitmap::IsZeroChunk(chunk)) {
            auto* usedBlock = response->Record.AddUsedBlocks();
            usedBlock->SetChunkIdx(chunk.ChunkIdx);
            usedBlock->SetData(chunk.Data.data(), chunk.Data.size());
        }
    }

    // serialize/deserialize for better testing (to catch the bug NBS-3934)
    auto serialized = response->Record.SerializeAsString();
    UNIT_ASSERT(response->Record.ParseFromString(serialized));

    ctx.Send(ev->Sender, response.release());
}

void TTestVolumeProxyActor::HandleGetChangedBlocksRequest(
    const TEvService::TEvGetChangedBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto& record = msg->Record;

    UNIT_ASSERT_VALUES_EQUAL(BaseDiskId, record.GetDiskId());
    UNIT_ASSERT_VALUES_EQUAL(BaseDiskCheckpointId, record.GetHighCheckpointId());
    UNIT_ASSERT_VALUES_EQUAL("", record.GetLowCheckpointId());

    auto response = std::make_unique<TEvService::TEvGetChangedBlocksResponse>();
    ui64 blockIndex = 0;

    TVector<ui8> changedBlocks((record.GetBlocksCount() + 7) / 8);

    auto fillBlock = [&](ui64 block) {
        if (block < record.GetStartIndex() || block >= record.GetStartIndex() + record.GetBlocksCount()) {
            return;
        }

        ui64 bit = block - record.GetStartIndex();
        changedBlocks[bit / 8] |= 1 << (bit % 8);
    };

    for (const auto& descr: BasePartitionContent) {
        if (std::holds_alternative<TBlob>(descr)) {
            const auto& blob = std::get<TBlob>(descr);
            for (ui64 block = blockIndex; block < blockIndex + blob.BlockCount; block++) {
                fillBlock(block);
            }
            blockIndex += blob.BlockCount;
        } else if (std::holds_alternative<TFresh>(descr)) {
            fillBlock(blockIndex);
            ++blockIndex;
        } else {
            Y_ABORT_UNLESS(std::holds_alternative<TEmpty>(descr));
            ++blockIndex;
        }
    }

    for (const auto& b: changedBlocks) {
        response->Record.MutableMask()->push_back(b);
    }

    ctx.Send(ev->Sender, response.release());
}

void TTestVolumeProxyActor::HandleKeepAliveRequest(
    const TEvVolumeProxy::TEvKeepAliveRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    UNIT_ASSERT_VALUES_EQUAL(BaseDiskId, msg->DiskId);

    ctx.Send(
        ev->Sender,
        std::make_unique<TEvVolumeProxy::TEvKeepAliveResponse>().release());
}

STFUNC(TTestVolumeProxyActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvVolume::TEvDescribeBlocksRequest, HandleDescribeBlocksRequest);
        HFunc(TEvVolume::TEvGetUsedBlocksRequest, HandleGetUsedBlocksRequest);
        HFunc(TEvService::TEvGetChangedBlocksRequest, HandleGetChangedBlocksRequest);
        HFunc(TEvVolumeProxy::TEvKeepAliveRequest, HandleKeepAliveRequest);
        IgnoreFunc(TEvVolume::TEvMapBaseDiskIdToTabletId);
        IgnoreFunc(TEvVolume::TEvClearBaseDiskIdToTabletIdMapping);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::VOLUME_PROXY,
                __PRETTY_FUNCTION__);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

bool EventHandler(
    ui64 tabletId,
    const TEvBlobStorage::TEvGet::TPtr& ev,
    TTestActorRuntimeBase& runtime,
    ui32 blockSize = DefaultBlockSize)
{
    bool result = false;

    auto* msg = ev->Get();

    auto response =
        std::make_unique<TEvBlobStorage::TEvGetResult>(
            NKikimrProto::OK, msg->QuerySize, 0 /* groupId */);

    for (ui32 i = 0; i < msg->QuerySize; ++i) {
        const auto& q = msg->Queries[i];
        const auto& blobId = q.Id;

        UNIT_ASSERT_C(
            !result || blobId.TabletID() == tabletId,
            "All blobs in one TEvGet request should belong to one partition;"
            " tabletId: " << tabletId <<
            " blobId: " << blobId);

        if (blobId.TabletID() == tabletId) {
            result = true;

            auto& r = response->Responses[i];

            r.Id = blobId;
            r.Status = NKikimrProto::OK;
            r.Shift = q.Shift;

            UNIT_ASSERT(q.Size % blockSize == 0);
            UNIT_ASSERT(q.Shift % blockSize == 0);

            auto blobOffset = q.Shift / blockSize;

            const auto blobEnd = blobOffset + q.Size / blockSize;
            for (; blobOffset < blobEnd; ++blobOffset) {
                UNIT_ASSERT_C(
                    blobOffset <= 0xff,
                    "Blob offset should fit in one byte");

                // Debugging is easier when block content is equal to blob offset.
                r.Buffer.Insert(r.Buffer.End(), TRope(TString(blockSize, char(blobOffset))));
            }
        }
    }

    if (result) {
        runtime.Schedule(
            new IEventHandle(
                ev->Sender,
                ev->Recipient,
                response.release(),
                0,
                ev->Cookie),
            TDuration());
    }
    return result;
}

}   // namespace

TPartitionWithRuntime NOverlayTest::SetupOverlayPartition(
    ui64 overlayTabletId,
    ui64 baseTabletId,
    const TPartitionContent& basePartitionContent,
    TMaybe<ui32> channelsCount,
    ui32 blockSize,
    ui32 blockCount,
    const NProto::TStorageServiceConfig& config,
    TMaybe<ui32> MaxBlocksInBlob)
{
    TPartitionWithRuntime result;

    result.Runtime = PrepareTestActorRuntime(
        config,
        blockCount,
        channelsCount,
        {
            "overlay-disk",
            "base-disk",
            "checkpoint",
            overlayTabletId,
            baseTabletId,
            NCloud::NProto::STORAGE_MEDIA_DEFAULT,
            MaxBlocksInBlob
        },
        std::make_unique<TTestVolumeProxyActor>(
            baseTabletId,
            "base-disk",
            "checkpoint",
            basePartitionContent,
            blockCount,
            blockSize));

    bool baseDiskIsMapped = false;
    result.Runtime->SetEventFilter([&]
        (TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev)
    {
        Y_UNUSED(runtime);

        if (ev->GetTypeRewrite() == TEvVolume::EvMapBaseDiskIdToTabletId) {
            const auto* msg = ev->Get<TEvVolume::TEvMapBaseDiskIdToTabletId>();

            UNIT_ASSERT_VALUES_EQUAL(msg->BaseDiskId, "base-disk");
            UNIT_ASSERT_VALUES_EQUAL(msg->BaseTabletId, baseTabletId);
            baseDiskIsMapped = true;
        }
        return false;
    });

    result.Partition = std::make_unique<TPartitionClient>(*result.Runtime);
    result.Partition->WaitReady();

    UNIT_ASSERT(baseDiskIsMapped);

    result.Runtime->SetEventFilter([baseTabletId, blockSize] (TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev) {
        bool handled = false;

        const auto wrapped =
            [&] (const auto& ev) {
                handled = EventHandler(baseTabletId, ev, runtime, blockSize);
            };

        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvGet, wrapped);
        }
        return handled;
    });

    return result;
}

namespace {

TString GetBlocksContent(
    const TPartitionContent& content,
    size_t blockSize = DefaultBlockSize)
{
    TString result;

    for (const auto& descr: content) {
        if (std::holds_alternative<TEmpty>(descr)) {
            result += TString(blockSize, char(0));
        } else if (std::holds_alternative<TBlob>(descr)) {
            const auto& blob = std::get<TBlob>(descr);
            for (auto i = 0; i < blob.BlockCount; ++i) {
                const auto blobOffset = blob.Offset + i;
                // Debugging is easier when block content is equal to blob offset.
                result += TString(blockSize, char(blobOffset));
            }
        } else if (std::holds_alternative<TFresh>(descr)) {
            const auto& fresh = std::get<TFresh>(descr);
            result += TString(blockSize, char(fresh.Value));
        } else {
            Y_ABORT_UNLESS(false);
        }
    }

    return result;
}

template <typename TRequest>
void SendUndeliverableRequest(
    TTestActorRuntimeBase& runtime,
    TAutoPtr<IEventHandle>& event,
    std::unique_ptr<TRequest> request)
{
    auto fakeRecipient = TActorId(
        event->Recipient.NodeId(),
        event->Recipient.PoolID(),
        0,
        event->Recipient.Hint());
    auto undeliveryActor = event->GetForwardOnNondeliveryRecipient();
    runtime.Send(
        new IEventHandle(
            fakeRecipient,
            event->Sender,
            request.release(),
            event->Flags,
            0,
            &undeliveryActor),
        0);
}

class TMockShuttle: public IShuttle
{
public:
    TMockShuttle(ui64 traceIdx, ui64 spanId)
        : IShuttle(traceIdx, spanId)
    {}

protected:
    bool DoAddProbe(TProbe*, const TParams&, ui64) override
    {
        return true;
    }

    void DoEndOfTrack() override
    {}

    void DoDrop() override
    {}

    void DoSerialize(TShuttleTrace&) override
    {}

    bool DoFork(TShuttlePtr& child) override
    {
        auto shuttle = MakeIntrusive<TMockShuttle>(GetTraceIdx(), GetSpanId());
        shuttle->SetNext(child);
        child = shuttle;
        child->SetParentSpanId(GetSpanId());
        return true;
    }

    bool DoJoin(const TShuttlePtr&) override
    {
        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TString GetBlockContent(char fill, size_t size)
{
    return TString(size, fill);
}

TString GetBlocksContent(char fill, ui32 blockCount, size_t blockSize)
{
    TString result;
    for (ui32 i = 0; i < blockCount; ++i) {
        result += GetBlockContent(fill, blockSize);
    }
    return result;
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

ui64 GetFreshBlobsCount(TPartitionClient& partition)
{
    return partition.StatPartition()->Record.GetStats().GetFreshBlobsCount();
}

TDiagnosticsConfigPtr CreateTestDiagnosticsConfig(
    NProto::TDiagnosticsConfig config)
{
    config.SetPassTraceIdToBlobstorage(true);
    return std::make_shared<TDiagnosticsConfig>(std::move(config));
}

void InitLogSettings(TTestActorRuntime& runtime)
{
    for (ui32 i = TBlockStoreComponents::START; i < TBlockStoreComponents::END;
         ++i)
    {
        runtime.SetLogPriority(i, NLog::PRI_INFO);
        // runtime.SetLogPriority(i, NLog::PRI_DEBUG);
    }
    // runtime.SetLogPriority(NLog::InvalidComponent, NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::BS_NODE, NLog::PRI_ERROR);
}

void InitTestActorRuntime(
    TTestActorRuntime& runtime,
    const NProto::TStorageServiceConfig& config,
    ui32 blockCount,
    ui32 channelCount,
    std::unique_ptr<TTabletStorageInfo> tabletInfo,
    TTestPartitionInfo partitionInfo,
    EStorageAccessMode storageAccessMode,
    NProto::TDiagnosticsConfig diagnosticsConfig,
    TControlBoard* controlBoard)
{
    auto controls = std::make_shared<TStorageConfigControls>(config);
    if (controlBoard) {
        controls->Register(*controlBoard);
    }
    auto storageConfig = std::make_shared<TStorageConfig>(
        config,
        std::make_shared<NFeatures::TFeaturesConfig>(
            NCloud::NProto::TFeaturesConfig()),
        std::move(controls));

    NProto::TPartitionConfig partConfig;

    partConfig.SetDiskId(partitionInfo.DiskId);
    partConfig.SetBaseDiskId(partitionInfo.BaseDiskId);
    partConfig.SetBaseDiskCheckpointId(partitionInfo.BaseDiskCheckpointId);
    partConfig.SetBaseDiskTabletId(partitionInfo.BaseTabletId);
    partConfig.SetStorageMediaKind(partitionInfo.MediaKind);

    partConfig.SetBlockSize(partitionInfo.BlockSize);
    partConfig.SetBlocksCount(blockCount);

    if (partitionInfo.MaxBlocksInBlob) {
        partConfig.SetMaxBlocksInBlob(*partitionInfo.MaxBlocksInBlob);
    }

    auto addChannel = [&](EChannelDataKind kind, const TString& poolKind)
    {
        auto* profile = partConfig.AddExplicitChannelProfiles();
        profile->SetDataKind(static_cast<ui32>(kind));
        profile->SetPoolKind(poolKind);
    };

    const ui32 freshChannelCount = partitionInfo.HasFreshChannel ? 1 : 0;
    const auto poolKinds = GetPoolKinds(
        *storageConfig,
        partitionInfo.MediaKind,
        partConfig.GetCloudId(),
        partConfig.GetFolderId(),
        partConfig.GetDiskId());
    addChannel(EChannelDataKind::System, poolKinds.System);
    addChannel(EChannelDataKind::Log, poolKinds.Log);
    addChannel(EChannelDataKind::Index, poolKinds.Index);
    for (ui32 i = 0; i < channelCount - DataChannelOffset - freshChannelCount;
         ++i)
    {
        if (i < partitionInfo.MixedChannelCount) {
            addChannel(EChannelDataKind::Mixed, poolKinds.Mixed);
        } else {
            addChannel(EChannelDataKind::Merged, poolKinds.Merged);
        }
    }

    if (partitionInfo.HasFreshChannel) {
        addChannel(EChannelDataKind::Fresh, poolKinds.Fresh);
    }

    auto diagConfig = CreateTestDiagnosticsConfig(std::move(diagnosticsConfig));

    auto createFunc = [=](const TActorId& owner, TTabletStorageInfo* info)
    {
        auto tablet = CreatePartitionTablet(
            owner,
            info,
            storageConfig,
            diagConfig,
            CreateProfileLogStub(),
            CreateBlockDigestGeneratorStub(),
            partConfig,
            storageAccessMode,
            0,   // partitionIndex
            1,   // siblingCount
            VolumeActorId,
            0,   // volumeTabletId
            partitionInfo.TidyUpPartitionMode &&
                *partitionInfo.TidyUpPartitionMode);
        return tablet.release();
    };

    auto bootstrapper =
        CreateTestBootstrapper(runtime, tabletInfo.release(), createFunc);
    runtime.EnableScheduleForActor(bootstrapper);
}

TString BuildRemoteHttpQuery(
    ui64 tabletId,
    const TVector<std::pair<TString, TString>>& keyValues,
    const TString& fragment)
{
    auto res = TStringBuilder() << "/app?TabletID=" << tabletId;
    for (const auto& p: keyValues) {
        res << "&" << p.first << "=" << p.second;
    }
    if (fragment) {
        res << "#" << fragment;
    }
    return res;
}

NProto::TStorageServiceConfig DefaultConfig(ui32 flushBlobSizeThreshold)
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

    return config;
}

std::unique_ptr<TTestActorRuntime> PrepareTestActorRuntime(
    NProto::TStorageServiceConfig config,
    ui32 blockCount,
    TMaybe<ui32> channelsCount,
    const TTestPartitionInfo& testPartitionInfo,
    IActorPtr volumeProxy,
    EStorageAccessMode storageAccessMode,
    NProto::TDiagnosticsConfig diagnosticsConfig,
    TControlBoard* controlBoard)
{
    auto runtime = std::make_unique<TTestBasicRuntime>(1);

    if (volumeProxy) {
        runtime->AddLocalService(
            MakeVolumeProxyServiceId(),
            TActorSetupCmd(volumeProxy.release(), TMailboxType::Simple, 0));
    }

    runtime->AddLocalService(
        VolumeActorId,
        TActorSetupCmd(new TDummyActor, TMailboxType::Simple, 0));

    runtime->AddLocalService(
        MakeHiveProxyServiceId(),
        TActorSetupCmd(new TDummyActor, TMailboxType::Simple, 0));

    runtime->AppendToLogSettings(
        TBlockStoreComponents::START,
        TBlockStoreComponents::END,
        GetComponentName);

    InitLogSettings(*runtime);

    SetupTabletServices(*runtime);

    std::unique_ptr<TTabletStorageInfo> tabletInfo(CreateTestTabletInfo(
        testPartitionInfo.TabletId,
        TTabletTypes::BlockStorePartition));

    if (channelsCount) {
        auto& channels = tabletInfo->Channels;
        channels.resize(*channelsCount);

        for (ui64 i = 0; i < channels.size(); ++i) {
            auto& channel = channels[i];
            channel.History.resize(1);
        }
    }

    InitTestActorRuntime(
        *runtime,
        config,
        blockCount,
        channelsCount ? *channelsCount : tabletInfo->Channels.size(),
        std::move(tabletInfo),
        testPartitionInfo,
        storageAccessMode,
        std::move(diagnosticsConfig),
        controlBoard);

    return runtime;
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TPartitionTest)
{
    Y_UNIT_TEST(ShouldWaitReady)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.StatPartition();
    }

    Y_UNIT_TEST(ShouldDieIfBootingTakesTooMuchTime)
    {
        NProto::TStorageServiceConfig config;
        config.SetPartitionBootTimeout(TDuration::Seconds(10).MilliSeconds());
        auto runtime = PrepareTestActorRuntime(std::move(config));

        bool tabletWasKilled = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() == TEvTablet::EvRestored) {
                    return true;
                } else if (
                    ev->GetTypeRewrite() == TEvents::TEvPoisonPill::EventType)
                {
                    tabletWasKilled = true;
                }
                return false;
            });

        TPartitionClient partition(*runtime);
        partition.SendWaitReadyRequest();

        runtime->DispatchEvents({}, TDuration::MilliSeconds(1));

        runtime->AdvanceCurrentTime(TDuration::Seconds(15));

        // Wait for partition to die
        auto options = TDispatchOptions();
        options.FinalEvents.emplace_back(TEvents::TEvPoisonPill::EventType);
        runtime->DispatchEvents(options, TDuration::MilliSeconds(100));

        UNIT_ASSERT(tabletWasKilled);
    }

    Y_UNIT_TEST(ShouldRecoverStateOnReboot)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.RebootTablet();

        partition.StatPartition();
    }

    Y_UNIT_TEST(ShouldRestoreMixedBlockCountInCompactionMapOnReboot)
    {
        NProto::TStorageServiceConfig config;
        config.SetMixedBlocksCountCompactionEnabledHDD(true);
        auto runtime = PrepareTestActorRuntime(std::move(config));

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);
        partition.Flush();

        auto counters = partition.GetCompactionCounters(0);
        UNIT_ASSERT_VALUES_EQUAL(3, counters->Counters.MixedBlockCount);

        partition.RebootTablet();
        partition.WaitReady();

        counters = partition.GetCompactionCounters(0);
        UNIT_ASSERT_VALUES_EQUAL(3, counters->Counters.MixedBlockCount);
    }

    Y_UNIT_TEST(ShouldStoreBlocks)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 3);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(3))
        );

        UNIT_ASSERT(stats.GetUserWriteCounters().GetExecTime() != 0);
    }

    Y_UNIT_TEST(ShouldStoreBlocksInFreshChannel)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 3);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(3))
        );

        UNIT_ASSERT(stats.GetUserWriteCounters().GetExecTime() != 0);
    }

    Y_UNIT_TEST(ShouldStoreBlocksAtTheEndOfAMaxSizeDisk)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        auto runtime = PrepareTestActorRuntime(
            config,
            MaxPartitionBlocksCount
        );

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blockRange = TBlockRange32::MakeClosedInterval(
            Max<ui32>() - 500,
            Max<ui32>() - 2);
        partition.WriteBlocks(blockRange, 1);

        for (auto blockIndex: xrange(blockRange)) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(1),
                GetBlockContent(partition.ReadBlocks(blockIndex))
            );
        }

        partition.WriteBlocks(Max<ui32>() - 2, 2);
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(Max<ui32>() - 2))
        );

        partition.Flush();
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(Max<ui32>() - 2))
        );

        partition.Compaction();
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(Max<ui32>() - 2))
        );
    }

    Y_UNIT_TEST(ShouldBatchSmallWritesToMixedChannelIfThresholdExceeded)
    {
        NProto::TStorageServiceConfig config;
        config.SetWriteRequestBatchingEnabled(true);
        config.SetWriteBlobThreshold(2_MB);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const ui32 blockCount = 1000;
        runtime->SetObserverFunc(
            PartitionBatchWriteCollector(*runtime, blockCount));

        for (ui32 i = 0; i < blockCount; ++i) {
            partition.SendWriteBlocksRequest(i, i);
        }

        for (ui32 i = 0; i < blockCount; ++i) {
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT(stats.GetMixedBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(blockCount - 1, stats.GetMixedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1, stats.GetFreshBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(blockCount, stats.GetUsedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            blockCount,
            stats.GetUserWriteCounters().GetRequestsCount());
        const auto batchCount = stats.GetUserWriteCounters().GetBatchCount();
        UNIT_ASSERT(batchCount < blockCount);
        UNIT_ASSERT(batchCount > 0);

        for (ui32 i = 0; i < blockCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(i),
                GetBlockContent(partition.ReadBlocks(i)));
        }

        UNIT_ASSERT(stats.GetUserWriteCounters().GetExecTime() != 0);

        // checking that drain-related counters are in a consistent state
        partition.Drain();
    }

    Y_UNIT_TEST(ShouldBatchIntersectingWrites)
    {
        NProto::TStorageServiceConfig config;
        config.SetWriteRequestBatchingEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc(PartitionBatchWriteCollector(*runtime, 1000));

        for (ui32 i = 0; i < 10; ++i) {
            for (ui32 j = 0; j < 100; ++j) {
                partition.SendWriteBlocksRequest(
                    TBlockRange32::WithLength(i * 100, j + 1),
                    i + 1);
            }
        }

        for (ui32 i = 0; i < 1000; ++i) {
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT(stats.GetMixedBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(999, stats.GetMixedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(100, stats.GetFreshBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1000, stats.GetUsedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            1000,
            stats.GetUserWriteCounters().GetRequestsCount());
        const auto batchCount = stats.GetUserWriteCounters().GetBatchCount();
        UNIT_ASSERT(batchCount < 1000);
        UNIT_ASSERT(batchCount > 0);

        for (ui32 i = 0; i < 10; ++i) {
            for (ui32 j = 0; j < 100; ++j) {
                UNIT_ASSERT_VALUES_EQUAL(
                    GetBlockContent(i + 1),
                    GetBlockContent(partition.ReadBlocks(i * 100 + j)));
            }
        }

        UNIT_ASSERT(stats.GetUserWriteCounters().GetExecTime() != 0);

        // checking that drain-related counters are in a consistent state
        partition.Drain();
    }

    Y_UNIT_TEST(ShouldRespectMaxBlobRangeSizeDuringBatching)
    {
        NProto::TStorageServiceConfig config = DefaultConfig();
        const auto maxBlobRangeSize = 2048;
        config.SetMaxBlobRangeSize(maxBlobRangeSize * 4_KB);
        config.SetWriteRequestBatchingEnabled(true);
        auto runtime = PrepareTestActorRuntime(config, maxBlobRangeSize * 2);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        for (ui32 i = 0; i < maxBlobRangeSize; ++i) {
            partition.SendWriteBlocksRequest(i % 2 ? i : maxBlobRangeSize + i, i);
        }

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvAddBlobsRequest: {
                        auto* msg = event->Get<TEvPartitionPrivate::TEvAddBlobsRequest>();
                        if (msg->Mode == EAddBlobMode::ADD_WRITE_RESULT) {
                            const auto& mixedBlobs = msg->MixedBlobs;
                            for (const auto& blob: mixedBlobs) {
                                const auto blobRangeSize =
                                    blob.Blocks.back() - blob.Blocks.front();
                                Cdbg << blobRangeSize << Endl;
                                UNIT_ASSERT(blobRangeSize <= maxBlobRangeSize);
                            }
                        }

                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        for (ui32 i = 0; i < maxBlobRangeSize; ++i) {
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT(stats.GetMixedBlobsCount());

        for (ui32 i = 0; i < maxBlobRangeSize; ++i) {
            const auto block =
                partition.ReadBlocks(i % 2 ? i : maxBlobRangeSize + i);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(i), GetBlockContent(block));
        }

        UNIT_ASSERT(stats.GetUserWriteCounters().GetExecTime() != 0);

        // checking that drain-related counters are in a consistent state
        partition.Drain();
    }

    Y_UNIT_TEST(ShouldStoreBlocksUsingLocalAPI)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto blockContent1 = GetBlockContent(1);
        partition.WriteBlocksLocal(1, blockContent1);
        auto blockContent2 = GetBlockContent(2);
        partition.WriteBlocksLocal(2, blockContent2);
        auto blockContent3 = GetBlockContent(3);
        partition.WriteBlocksLocal(3, blockContent3);

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(3, stats.GetFreshBlocksCount());

        {
            TString block(DefaultBlockSize, 0);
            partition.ReadBlocksLocal(1, block);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(1), block);
        }

        {
            TString block(DefaultBlockSize, 0);
            partition.ReadBlocksLocal(2, block);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(2), block);
        }

        {
            TString block(DefaultBlockSize, 0);
            partition.ReadBlocksLocal(3, block);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(3), block);
        }
    }

    Y_UNIT_TEST(ShouldRecoverBlocksOnReboot)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.ZeroBlocks(4);
        partition.WriteBlocks(2, 2);
        partition.ZeroBlocks(5);
        partition.WriteBlocks(3, 3);
        partition.ZeroBlocks(6);

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(6, stats.GetFreshBlocksCount());

        auto partitionInfo = partition.GetPartitionInfo();
        auto value =
            NJson::ReadJsonFastTree(partitionInfo->Record.GetPayload());
        auto stateJson = value["State"];
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            stateJson["FreshBlocksFromChannel"].GetInteger());
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            stateJson["FreshBlocksFromDb"].GetInteger());

        partition.RebootTablet();

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(3))
        );

        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlockContent(partition.ReadBlocks(4))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlockContent(partition.ReadBlocks(5))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlockContent(partition.ReadBlocks(6))
        );
    }

    Y_UNIT_TEST(ShouldKeepIndexCountersEmptyByDefault)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);
        partition.ZeroBlocks(4);
        partition.Flush();
        partition.Flush();

        const auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMixedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());

        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedIndexBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedIndexBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedIndexBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedIndexBlobsCount());
    }

    Y_UNIT_TEST(ShouldClassifyBlobCountersByChannelAndIndexKindWhenEnabled)
    {
        auto config = DefaultConfig();
        config.SetExtendedBlobCountersEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);
        partition.ZeroBlocks(4);
        partition.Flush();
        partition.Flush();

        const auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMergedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());

        UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMixedIndexBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedIndexBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedIndexBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedIndexBlobsCount());

        ui64 mixedBytesCount = 0;
        ui64 mergedBytesCount = 0;
        ui64 logicalMixedBytesCount = 0;
        ui64 logicalMergedBytesCount = 0;
        ui64 mixedIndexBytesCount = 0;
        ui64 mergedIndexBytesCount = 0;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() ==
                    TEvStatsService::EvVolumePartCounters)
                {
                    const auto* msg =
                        event->Get<TEvStatsService::TEvVolumePartCounters>();
                    const auto& counters = msg->DiskCounters->Simple;
                    mixedBytesCount = counters.MixedBytesCount.Value;
                    mergedBytesCount = counters.MergedBytesCount.Value;
                    logicalMixedBytesCount =
                        counters.LogicalMixedBytesCount.Value;
                    logicalMergedBytesCount =
                        counters.LogicalMergedBytesCount.Value;
                    mixedIndexBytesCount = counters.MixedIndexBytesCount.Value;
                    mergedIndexBytesCount = counters.MergedIndexBytesCount.Value;
                }
                return false;
            });

        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvStatsService::EvVolumePartCounters);
        runtime->DispatchEvents(options);

        UNIT_ASSERT_VALUES_EQUAL(0, mixedBytesCount);
        UNIT_ASSERT_VALUES_EQUAL(3 * DefaultBlockSize, mergedBytesCount);
        UNIT_ASSERT_VALUES_EQUAL(0, logicalMixedBytesCount);
        UNIT_ASSERT_VALUES_EQUAL(3 * DefaultBlockSize, logicalMergedBytesCount);
        UNIT_ASSERT_VALUES_EQUAL(3 * DefaultBlockSize, mixedIndexBytesCount);
        UNIT_ASSERT_VALUES_EQUAL(0, mergedIndexBytesCount);
    }


    Y_UNIT_TEST(ShouldMergeVersionsOnRead)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);
        partition.Flush();

        partition.WriteBlocks(1, 11);
        partition.Flush();

        partition.WriteBlocks(2, 22);
        partition.Flush();

        partition.WriteBlocks(3, 33);
        // partition.Flush();

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(11),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(22),
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(33),
            GetBlockContent(partition.ReadBlocks(3))
        );
    }

    Y_UNIT_TEST(ShouldFillCompactionTimeCounters)
    {
        auto runtime = PrepareTestActorRuntime();

        ui64 compactionTxTime = 0;
        ui64 compactionReadBlobsTime = 0;
        ui64 compactionWriteBlobsTime = 0;
        ui64 compactionAddBlobsTime = 0;
        ui64 compactionTotalTime = 0;
        ui64 compactionExecutionTime = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvCompactionRequest:
                    case TEvPartitionPrivate::EvCompactionCompleted:
                    case TEvPartitionPrivate::EvAddBlobsRequest:
                    case TEvPartitionPrivate::EvAddBlobsResponse:
                    case TEvPartitionCommonPrivate::EvReadBlobRequest:
                    case TEvPartitionCommonPrivate::EvReadBlobResponse:
                    case TEvPartitionCommonPrivate::EvWriteBlobRequest:
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse:
                    case TEvPartitionCommonPrivate::EvPatchBlobRequest:
                    case TEvBlobStorage::EvPut:
                    case TEvPartitionCommonPrivate::EvExecuteTransactions:
                    case TEvPartitionCommonPrivate::EvPatchBlobResponse: {
                        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(1));
                        break;
                    }
                    case TEvStatsService::EvVolumePartCounters: {
                        auto* msg =
                            event->Get<TEvStatsService::TEvVolumePartCounters>();
                        const auto& cc = msg->DiskCounters->Cumulative;
                        compactionTxTime = cc.CompactionTxTime.Value;
                        compactionReadBlobsTime =
                            cc.CompactionReadBlobsTime.Value;
                        compactionWriteBlobsTime =
                            cc.CompactionWriteBlobsTime.Value;
                        compactionAddBlobsTime =
                            cc.CompactionAddBlobsTime.Value;
                        compactionTotalTime = cc.CompactionTotalTime.Value;
                        compactionExecutionTime =
                            cc.CompactionExecutionTime.Value;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);
        partition.Flush();

        partition.WriteBlocks(1, 11);
        partition.Flush();

        partition.WriteBlocks(2, 22);
        partition.Flush();

        partition.WriteBlocks(3, 33);
        partition.Flush();

        partition.Compaction();

        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvStatsService::EvVolumePartCounters);
            runtime->DispatchEvents(options);
        }

        UNIT_ASSERT(compactionTxTime > 0);
        UNIT_ASSERT(compactionReadBlobsTime > 0);
        UNIT_ASSERT(compactionWriteBlobsTime > 0);
        UNIT_ASSERT(compactionAddBlobsTime > 0);
        UNIT_ASSERT(compactionTotalTime > 0);
        UNIT_ASSERT(compactionExecutionTime > 0);

        UNIT_ASSERT(
            compactionTotalTime >= compactionTxTime + compactionReadBlobsTime +
                                      compactionWriteBlobsTime +
                                      compactionAddBlobsTime);
    }

    Y_UNIT_TEST(ShouldRespectCleanupDelay)
    {
        auto config = DefaultConfig();
        config.SetCleanupThreshold(1);
        config.SetMinCleanupDelay(10000);
        config.SetMaxCleanupDelay(10000);
        config.SetCleanupScoreHistorySize(1);
        config.SetCollectGarbageThreshold(999999);

        auto runtime = PrepareTestActorRuntime(config);
        runtime->AdvanceCurrentTime(TDuration::Seconds(10));

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 2);

        partition.Compaction();

        // wait for background operations completion
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageQueueSize());
        }

        runtime->AdvanceCurrentTime(TDuration::Seconds(10));

        // wait for background operations completion
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetGarbageQueueSize());
        }
    }

    Y_UNIT_TEST(ShouldZeroBlocks)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);

        partition.Flush();
        partition.ZeroBlocks(2);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(3))
        );

        partition.Flush();
        partition.ZeroBlocks(3);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(3))
        );
    }

    Y_UNIT_TEST(ShouldZeroBlocksWrittenToFreshChannelAfterReboot)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.ZeroBlocks(1);

        partition.RebootTablet();

        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(1))
        );
    }

    Y_UNIT_TEST(ShouldReadZeroFromUninitializedBlock)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        // partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(3))
        );

        partition.Flush();

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(3))
        );
    }

    Y_UNIT_TEST(ShouldZeroLargeNumberOfBlocks)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount));
        partition.ZeroBlocks(TBlockRange32::WithLength(0, MaxBlocksCount));

        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(0))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(MaxBlocksCount / 2))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetBlockContent(partition.ReadBlocks(MaxBlocksCount - 1))
        );
    }

    Y_UNIT_TEST(ShouldCleanupBlobs)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
        }

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 1);

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 2);

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
        }

        partition.Compaction();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMergedBlobsCount());
        }

        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldPerformCheckpointAwareCleanupCorrectly)
    {
        auto config = DefaultConfig();
        config.SetCheckpointAwareCleanupEnabled(true);
        // Keep background cleanup/GC from interfering with the scenario.
        config.SetCleanupThreshold(999999);
        config.SetCollectGarbageThreshold(999999);
        // Process the entire cleanup queue at once.
        config.SetMaxBlobsToCleanup(999999);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 2);
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 3);
        partition.CreateCheckpoint("c1");
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 4);
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 5);
        partition.CreateCheckpoint("c2");
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 6);
        partition.Compaction();

        ui64 initialCleanupQueueSize = 10;

        auto assertCleanupQueueSize = [&](ui32 expectedSize)
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                expectedSize + 1,
                stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedSize * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(
                initialCleanupQueueSize - expectedSize,
                stats.GetGarbageQueueSize());
        };

        assertCleanupQueueSize(initialCleanupQueueSize);

        partition.Cleanup();
        assertCleanupQueueSize(6);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(5),
            GetBlockContent(partition.ReadBlocks(0, "c2")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.DeleteCheckpoint("c1");
        partition.Cleanup();
        assertCleanupQueueSize(2);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(5),
            GetBlockContent(partition.ReadBlocks(0, "c2")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.DeleteCheckpoint("c2");
        partition.Cleanup();
        assertCleanupQueueSize(0);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));
    }

    Y_UNIT_TEST(ShouldRunCheckpointAwareCleanupInBatchesCorrectly)
    {
        auto config = DefaultConfig();
        config.SetCheckpointAwareCleanupEnabled(true);
        // Keep background cleanup/GC from interfering with the scenario.
        config.SetCleanupThreshold(999999);
        config.SetCollectGarbageThreshold(999999);
        // Process the cleanup in batches of 2 items.
        config.SetMaxBlobsToCleanup(2);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 2);
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 3);
        partition.CreateCheckpoint("c1");
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 4);
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 5);
        partition.CreateCheckpoint("c2");
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 6);
        partition.Compaction();

        auto assertCleanupQueueSize =
            [&](ui32 expectedCleanupQueueSize, ui32 expectedGarbageQueueSize)
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                expectedCleanupQueueSize + 1,
                stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedCleanupQueueSize * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedGarbageQueueSize,
                stats.GetGarbageQueueSize());
        };

        assertCleanupQueueSize(10, 0);

        partition.Cleanup();
        assertCleanupQueueSize(8, 2);
        // Should skip the next 6 items.
        partition.Cleanup();
        assertCleanupQueueSize(8, 2);
        partition.Cleanup();
        assertCleanupQueueSize(8, 2);
        partition.Cleanup();
        assertCleanupQueueSize(8, 2);
        partition.Cleanup();
        assertCleanupQueueSize(6, 4);
        // No more items to cleanup.
        partition.Cleanup();
        assertCleanupQueueSize(6, 4);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(5),
            GetBlockContent(partition.ReadBlocks(0, "c2")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.DeleteCheckpoint("c2");

        // Should skip the first two items.
        partition.Cleanup();
        assertCleanupQueueSize(6, 4);

        // Should not process the skipped items again after the tablet reboot.
        partition.RebootTablet();
        // Garbage is automatically collected after the tablet reboot.
        assertCleanupQueueSize(6, 0);

        partition.Cleanup();
        assertCleanupQueueSize(4, 2);

        partition.Cleanup();
        assertCleanupQueueSize(2, 4);
        // No more items to cleanup.
        partition.Cleanup();
        assertCleanupQueueSize(2, 4);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.DeleteCheckpoint("c1");

        partition.Cleanup();
        assertCleanupQueueSize(0, 6);
        // No more items to cleanup.
        partition.Cleanup();
        assertCleanupQueueSize(0, 6);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));
    }

    Y_UNIT_TEST(
        ShouldTriggerCleanupWithRespectToCleanupThresholdWhenCheckpointAwareCleanupEnabled)
    {
        auto config = DefaultConfig();
        config.SetCheckpointAwareCleanupEnabled(true);
        // Should not trigger cleanup if there are less than 3 items in the
        // cleanup queue.
        config.SetCleanupThreshold(3);
        // Keep background GC from interfering with the scenario.
        config.SetCollectGarbageThreshold(999999);
        // Process the cleanup in batches of 3 items.
        config.SetMaxBlobsToCleanup(3);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 2);
        partition.CreateCheckpoint("c1");
        partition.Compaction();
        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 3);
        partition.Compaction();

        // Wait for background operations completion.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                3 * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetGarbageQueueSize());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 4);
        partition.Compaction();

        // Wait for background operations completion.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                2 * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(4, stats.GetGarbageQueueSize());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 5);
        partition.Compaction();

        // Wait for background operations completion.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                4 * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(4, stats.GetGarbageQueueSize());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(5),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.DeleteCheckpoint("c1");

        // Wait for background operations completion.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                1 * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(7, stats.GetGarbageQueueSize());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(5),
            GetBlockContent(partition.ReadBlocks(0)));

        partition.WriteBlocks(TBlockRange32::WithLength(0, MaxBlocksCount), 6);
        partition.Compaction();

        // Wait for background operations completion.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                0 * MaxBlocksCount * DefaultBlockSize,
                stats.GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(10, stats.GetGarbageQueueSize());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(6),
            GetBlockContent(partition.ReadBlocks(0)));
    }

    Y_UNIT_TEST(ShouldReadFromCheckpoint)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("checkpoint1");

        partition.Flush();
        partition.WriteBlocks(1, 2);
        partition.CreateCheckpoint("checkpoint2");

        partition.Flush();
        partition.WriteBlocks(1, 3);
        partition.CreateCheckpoint("checkpoint3");

        partition.WriteBlocks(1, 4);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1, "checkpoint1"))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(1, "checkpoint2"))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3),
            GetBlockContent(partition.ReadBlocks(1, "checkpoint3"))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4),
            GetBlockContent(partition.ReadBlocks(1))
        );
    }

    Y_UNIT_TEST(ShouldKillTabletIfCriticalFailureDuringWriteBlocks)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                        auto* msg = event->Get<TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                        auto& e = const_cast<NProto::TError&>(msg->Error);
                        e.SetCode(E_REJECTED);
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(0, MaxBlocksCount));
        auto response = partition.RecvWriteBlocksResponse();

        UNIT_ASSERT(FAILED(response->GetStatus()));
    }

    Y_UNIT_TEST(ShouldKillTabletIfCriticalFailureDuringFlush)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 10));
        partition.WriteBlocks(TBlockRange32::WithLength(10, 10));
        partition.WriteBlocks(TBlockRange32::WithLength(20, 10));

        int pillCount = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvents::TSystem::PoisonPill: {
                        ++pillCount;
                        break;
                    }
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                        auto* msg = event->Get<TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                        auto& e = const_cast<NProto::TError&>(msg->Error);
                        e.SetCode(E_REJECTED);
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.SendFlushRequest();
        auto response = partition.RecvFlushResponse();

        UNIT_ASSERT(FAILED(response->GetStatus()));
    }

    auto BuildEvGetBreaker(ui32 blockCount, bool& broken) {
        return [blockCount, &broken] (TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvGetResult: {
                    auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                    ui32 totalSize = 0;
                    for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                        totalSize += msg->Responses[i].Buffer.size();
                    }
                    if (totalSize == blockCount * DefaultBlockSize) {
                        // it's our blob
                        msg->Responses[0].Status = NKikimrProto::NODATA;
                        broken = true;
                    }

                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        };
    }

    Y_UNIT_TEST(ShouldReturnErrorIfNODATABlocksAreDetectedInDefaultStorageAccessMode)
    {
        auto runtime = PrepareTestActorRuntime(
            DefaultConfig(),
            1024,
            {},
            TTestPartitionInfo(),
            {},
            EStorageAccessMode::Default
        );

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        bool broken = false;
        runtime->SetObserverFunc(BuildEvGetBreaker(777, broken));

        partition.WriteBlocks(TBlockRange32::WithLength(0, 777), 1);
        partition.SendReadBlocksRequest(TBlockRange32::WithLength(0, 777));
        auto response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT(broken);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldMarkNODATABlocksInRepairStorageAccessMode)
    {
        auto runtime = PrepareTestActorRuntime(
            DefaultConfig(),
            1024,
            {},
            TTestPartitionInfo(),
            {},
            EStorageAccessMode::Repair
        );

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        bool broken = false;
        runtime->SetObserverFunc(BuildEvGetBreaker(777, broken));

        partition.WriteBlocks(TBlockRange32::WithLength(0, 777), 1);
        partition.SendReadBlocksRequest(TBlockRange32::WithLength(0, 777));
        auto response = partition.RecvReadBlocksResponse();
        Y_ABORT_UNLESS(broken);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetError().GetCode());

        const auto& blocks = response->Record.GetBlocks();
        UNIT_ASSERT_EQUAL(777, blocks.BuffersSize());
        for (size_t i = 0; i < blocks.BuffersSize(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBrokenDataMarker(),
                blocks.GetBuffers(i)
            );
        }
    }

    Y_UNIT_TEST(ShouldSkipMarkerChecksumOnlyInRepairStorageAccessMode)
    {
        for (const auto mode:
             {EStorageAccessMode::Default, EStorageAccessMode::Repair})
        {
            auto config = DefaultConfig();
            config.SetCheckBlockChecksumsInBlobsUponRead(true);
            auto runtime = PrepareTestActorRuntime(
                config,
                1024,
                {},
                TTestPartitionInfo(),
                {},
                mode);
            TPartitionClient partition(*runtime);
            partition.WaitReady();

            const auto range = TBlockRange32::WithLength(0, 1024);
            partition.WriteBlocks(range, 1);
            ui32 replacedResponses = 0;
            runtime->SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    if (event->GetTypeRewrite() == TEvBlobStorage::EvGetResult)
                    {
                        auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                        for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                            auto& response = msg->Responses[i];
                            if (response.Buffer.size() ==
                                range.Size() * DefaultBlockSize)
                            {
                                auto data =
                                    GetBlockContent(1, response.Buffer.size());
                                data.replace(
                                    0,
                                    DefaultBlockSize,
                                    GetBrokenDataMarker());
                                response.Buffer = TRope(std::move(data));
                                ++replacedResponses;
                            }
                        }
                    }
                    return TTestActorRuntime::DefaultObserverFunc(event);
                });

            const auto expectedStatus =
                mode == EStorageAccessMode::Repair ? S_OK : E_REJECTED;
            partition.SendReadBlocksRequest(range);
            UNIT_ASSERT_VALUES_EQUAL(
                expectedStatus,
                partition.RecvReadBlocksResponse()->GetStatus());
            UNIT_ASSERT_VALUES_EQUAL(1, replacedResponses);

            partition.SendCompactionRequest(0);
            UNIT_ASSERT_VALUES_EQUAL(
                expectedStatus,
                partition.RecvCompactionResponse()->GetStatus());
            UNIT_ASSERT_VALUES_EQUAL(2, replacedResponses);
        }
    }

    Y_UNIT_TEST(ShouldVerifyOnlyUnrepairedBlockChecksums)
    {
        for (const bool splitCompactionTx: {false, true}) {
            for (const bool partialRepair: {false, true}) {
                for (const bool corruptHealthyBlock: {false, true}) {
                    if (!partialRepair && corruptHealthyBlock) {
                        continue;
                    }

                    auto config = DefaultConfig();
                    config.SetCheckBlockChecksumsInBlobsUponRead(true);
                    config.SetSplitCompactionTxEnabled(splitCompactionTx);
                    auto runtime = PrepareTestActorRuntime(
                        config,
                        1024,
                        {},
                        TTestPartitionInfo(),
                        {},
                        EStorageAccessMode::Repair);
                    TPartitionClient partition(*runtime);
                    partition.WaitReady();

                    const auto range = TBlockRange32::WithLength(0, 1024);
                    partition.WriteBlocks(range, 1);
                    if (partialRepair) {
                        // Leave two disjoint ranges in the original blob.
                        partition.WriteBlocks(1, 2);
                        partition.Flush();
                    }

                    ui32 repairedResponses = 0;
                    ui32 corruptedResponses = 0;
                    auto observer = runtime->SetObserverFunc(
                        [&](TAutoPtr<IEventHandle>& event)
                        {
                            if (event->GetTypeRewrite() ==
                                TEvBlobStorage::EvGetResult)
                            {
                                auto* msg =
                                    event->Get<TEvBlobStorage::TEvGetResult>();
                                for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                                    auto& response = msg->Responses[i];
                                    if (response.Id.BlobSize() !=
                                        range.Size() * DefaultBlockSize)
                                    {
                                        continue;
                                    }
                                    if (response.Shift == 0) {
                                        response.Status = NKikimrProto::NODATA;
                                        response.Buffer = TRope();
                                        ++repairedResponses;
                                    } else if (corruptHealthyBlock) {
                                        response.Buffer = TRope(TString(
                                            response.Buffer.size(),
                                            'x'));
                                        ++corruptedResponses;
                                    }
                                }
                            }
                            return TTestActorRuntime::DefaultObserverFunc(
                                event);
                        });

                    partition.SendReadBlocksRequest(range);
                    auto readResponse = partition.RecvReadBlocksResponse();
                    UNIT_ASSERT(repairedResponses > 0);
                    UNIT_ASSERT_VALUES_EQUAL(
                        corruptHealthyBlock ? E_REJECTED : S_OK,
                        readResponse->GetStatus());
                    if (!corruptHealthyBlock) {
                        const auto& blocks = readResponse->Record.GetBlocks();
                        UNIT_ASSERT_VALUES_EQUAL(
                            range.Size(),
                            blocks.BuffersSize());
                        for (ui32 i = 0; i < range.Size(); ++i) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                !partialRepair || i == 0
                                    ? TString(GetBrokenDataMarker())
                                    : GetBlockContent(i == 1 ? 2 : 1),
                                blocks.GetBuffers(i));
                        }
                    } else {
                        UNIT_ASSERT(corruptedResponses > 0);
                    }

                    repairedResponses = 0;
                    corruptedResponses = 0;
                    partition.SendCompactionRequest(0);
                    auto compactionResponse =
                        partition.RecvCompactionResponse();
                    UNIT_ASSERT(repairedResponses > 0);
                    UNIT_ASSERT_VALUES_EQUAL(
                        corruptHealthyBlock ? E_REJECTED : S_OK,
                        compactionResponse->GetStatus());
                    if (corruptHealthyBlock) {
                        UNIT_ASSERT(corruptedResponses > 0);
                    }

                    runtime->SetObserverFunc(std::move(observer));
                    if (!corruptHealthyBlock) {
                        // Compaction must persist marker checksums so future
                        // reads and compactions can verify the repaired data.
                        auto response = partition.ReadBlocks(range);
                        UNIT_ASSERT_VALUES_EQUAL(
                            readResponse->Record.GetBlocks()
                                .SerializeAsString(),
                            response->Record.GetBlocks().SerializeAsString());
                        partition.Compaction(0);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectRequestForBlockOutOfRange)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            partition.WriteBlocks(TBlockRange32::MakeOneBlock(1023));
        }

        {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(1023, 2));
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        {
            partition.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(1024));
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldNotCauseUI32IntergerOverflow)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), Max<ui32>());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            auto range = TBlockRange32::MakeOneBlock(Max<ui32>() - 1);
            partition.WriteBlocks(range);
            partition.ReadBlocks(Max<ui32>() - 1);
        }

        {
            auto range =
                TBlockRange32::MakeClosedInterval(Max<ui32>() - 1, Max<ui32>());
            partition.SendWriteBlocksRequest(range);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        {
            auto range = TBlockRange32::MakeOneBlock(Max<ui32>() - 1);
            auto blockContent = GetBlockContent(1);
            partition.WriteBlocksLocal(range, blockContent);
            partition.ReadBlocks(Max<ui32>() - 1);
        }

        {
            auto range =
                TBlockRange32::MakeClosedInterval(Max<ui32>() - 1, Max<ui32>());
            auto blockContent = GetBlockContent(1);
            partition.SendWriteBlocksLocalRequest(range, blockContent);
            auto response = partition.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        {
            auto range =
                TBlockRange32::MakeClosedInterval(Max<ui32>() - 1, Max<ui32>());
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize));
            partition.SendReadBlocksLocalRequest(range, std::move(sglist));
            auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldSupportCheckpointOperations)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.CreateCheckpoint("checkpoint1");
        partition.DeleteCheckpoint("checkpoint1");

        partition.CreateCheckpoint("checkpoint1");
        partition.DeleteCheckpoint("checkpoint1");
        partition.DeleteCheckpoint("checkpoint1");

        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.DeleteCheckpoint("checkpoint1", "id1");

        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.DeleteCheckpoint("checkpoint1", "id2");

        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.DeleteCheckpoint("checkpoint1", "id2");
        partition.DeleteCheckpoint("checkpoint1", "id2");

        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.DeleteCheckpoint("checkpoint1", "id2");
        partition.DeleteCheckpoint("checkpoint1", "id3");

        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.CreateCheckpoint("checkpoint1", "id2");
        partition.DeleteCheckpoint("checkpoint1", "id2");

        partition.CreateCheckpoint("checkpoint1", "id1");
        partition.DeleteCheckpoint("checkpoint2", "id1");
    }

    Y_UNIT_TEST(ShouldDeleteCheckpointAfterDeleteCheckpointData)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.CreateCheckpoint("checkpoint1");
        partition.DeleteCheckpointData("checkpoint1");

        auto responseDelete = partition.DeleteCheckpoint("checkpoint1");
        UNIT_ASSERT_VALUES_EQUAL(S_OK, responseDelete->GetStatus());
    }

    Y_UNIT_TEST(ShouldDeleteCheckpointAfterDeleteCheckpointDataAndReboot)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("checkpoint1");
        partition.Flush();
        partition.WriteBlocks(1, 2);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(1, "checkpoint1"))
        );
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(1))
        );

        partition.CreateCheckpoint("checkpoint1");
        partition.DeleteCheckpointData("checkpoint1");

        partition.SendReadBlocksRequest(1, "checkpoint1");
        auto response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response->GetStatus());

        partition.RebootTablet();
        partition.WaitReady();

        partition.SendReadBlocksRequest(1, "checkpoint1");
        response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response->GetStatus());

        {
            auto responseDelete = partition.DeleteCheckpoint("checkpoint1");
            UNIT_ASSERT_VALUES_EQUAL(S_OK, responseDelete->GetStatus());
        }
        {
            auto responseCreate = partition.CreateCheckpoint("checkpoint1");
            UNIT_ASSERT_VALUES_EQUAL(S_OK, responseCreate->GetStatus());
        }
        {
            auto responseDelete = partition.DeleteCheckpoint("checkpoint1");
            UNIT_ASSERT_VALUES_EQUAL(S_OK, responseDelete->GetStatus());
        }
        {
            partition.CreateCheckpoint("checkpoint1", "id1");
            partition.DeleteCheckpointData("checkpoint1");
            auto responseCreate = partition.CreateCheckpoint("checkpoint1", "id1");
            UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, responseCreate->GetStatus());
        }
    }

    Y_UNIT_TEST(ShouldSupportCheckpointsWithoutData) {
        auto runtime = PrepareTestActorRuntime(DefaultConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("checkpoint_without_data", "id1", true);
        partition.Flush();
        partition.WriteBlocks(1, 2);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(1))
        );

        partition.SendReadBlocksRequest(1, "checkpoint_without_data");
        auto response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response->GetStatus());

        {
            auto responseDelete = partition.DeleteCheckpoint("checkpoint_without_data");
            UNIT_ASSERT_VALUES_EQUAL(S_OK, responseDelete->GetStatus());
        }
        {
            auto responseCreate = partition.CreateCheckpoint("checkpoint1", "id2", true);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, responseCreate->GetStatus());
        }
        {
            auto responseDeleteData =  partition.DeleteCheckpointData("checkpoint1");
            UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, responseDeleteData->GetStatus());
        }
        {
            auto responseCreateSame = partition.CreateCheckpoint("checkpoint1", "id3");
            UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, responseCreateSame->GetStatus());
        }
        {
            auto responseDelete =  partition.DeleteCheckpoint("checkpoint1");
            UNIT_ASSERT_VALUES_EQUAL(S_OK, responseDelete->GetStatus());
        }
    }

    Y_UNIT_TEST(ShouldRejectCheckpointRequestWhenCheckpointIsInFlight)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        bool interceptEvent = false;

        std::unique_ptr<IEventHandle> putEvent;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                    auto* msg = event->Get<TEvBlobStorage::TEvPut>();

                    if (msg->Id.Channel() == 0 && interceptEvent) {
                        putEvent.reset(event.Release());
                        interceptEvent = false;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        interceptEvent = true;
        partition.SendCreateCheckpointRequest("cp1", "id1");

        runtime->DispatchEvents({}, 10ms);
        UNIT_ASSERT(putEvent);

        {
            partition.SendCreateCheckpointRequest("cp1", "id2");
            auto response = partition.RecvCreateCheckpointResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        {
            partition.SendDeleteCheckpointRequest("cp1");
            auto response = partition.RecvDeleteCheckpointResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        runtime->SendAsync(putEvent.release());

        auto response = partition.RecvCreateCheckpointResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

        partition.DeleteCheckpoint("cp1");
        partition.CreateCheckpoint("cp1", "id2");
    }

    Y_UNIT_TEST(ShouldRejectWriteRequestsIfDataChannelsAreYellow)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 2048);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc(StorageStateChanger(
            NKikimrBlobStorage::StatusDiskSpaceLightYellowMove |
            NKikimrBlobStorage::StatusDiskSpaceYellowStop));

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

        {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1024));
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyTrackYellowChannelsInBackground)
    {
        const auto channelCount = 6;
        const auto groupCount = channelCount - DataChannelOffset;

        TTestEnv env(0, 1, channelCount, groupCount);
        auto& runtime = env.GetRuntime();
        auto tabletId = InitTestActorRuntime(env, runtime, channelCount, channelCount);

        TPartitionClient partition(runtime, 0, tabletId);
        partition.WaitReady();

        // one data channel yellow => ok
        {
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({
                        env.GetGroupIds()[1],
                    }),
                    TVector<ui32>({
                        env.GetGroupIds()[1],
                    }),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({},  TDuration::Seconds(1));

        {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1024));
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        // all channels yellow => failure
        {
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({
                        env.GetGroupIds()[0],
                        env.GetGroupIds()[1],
                    }),
                    TVector<ui32>({
                        env.GetGroupIds()[0],
                        env.GetGroupIds()[1],
                    }),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({},  TDuration::Seconds(1));

        {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1024));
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

        runtime.DispatchEvents({},  TDuration::Seconds(1));

        {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1024));
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        // TODO: the state may be neither yellow nor green (e.g. orange) -
        // this case is not supported in the background check, but should be
    }

    Y_UNIT_TEST(ShouldValidateMaxChangedBlocksRangeBlocksCount)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), 1 << 21);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            partition.SendGetChangedBlocksRequest(
                TBlockRange32::WithLength(0, 1 << 21),
                "",
                "",
                false);

            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                partition.RecvGetChangedBlocksResponse()->GetError().GetCode());
        }

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1 << 20),
                "",
                "",
                false);

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }
    }

    Y_UNIT_TEST(ShouldSeeChangedFreshBlocksInChangedBlocksRequest)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 2048);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0,1);
        partition.WriteBlocks(1,1);
        partition.CreateCheckpoint("cp1");

        partition.WriteBlocks(1,2);
        partition.WriteBlocks(2,2);
        partition.CreateCheckpoint("cp2");

        auto response = partition.GetChangedBlocks(
            TBlockRange32::WithLength(0, 1024),
            "cp1",
            "cp2",
            false);

        UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
        UNIT_ASSERT_VALUES_EQUAL(6, response->Record.GetMask()[0]);
    }

    Y_UNIT_TEST(ShouldSeeChangedMergedBlocksInChangedBlocksRequest)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(1024, 1024), 1);
        partition.CreateCheckpoint("cp1");

        partition.WriteBlocks(TBlockRange32::WithLength(1024,1024), 2);
        partition.WriteBlocks(TBlockRange32::WithLength(2048,1024), 2);
        partition.CreateCheckpoint("cp2");

        auto response = partition.GetChangedBlocks(
            TBlockRange32::WithLength(0, 3072),
            "cp1",
            "cp2",
            false);

        const auto& mask = response->Record.GetMask();
        UNIT_ASSERT_VALUES_EQUAL(384, mask.size());
        AssertEqual(
            TVector<ui8>(256, 255),
            TVector<ui8>(mask.begin() + 128, mask.end())
        );
    }

    Y_UNIT_TEST(ShouldUseZeroCommitIdWhenLowCheckpointIdIsNotSet)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0, 1);
        partition.CreateCheckpoint("cp1");
        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("cp2");

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 3072),
                "cp1",
                "cp2",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(384, mask.size());
            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetMask()[0]);
        }
        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 3072),
                "",
                "cp2",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(384, mask.size());
            UNIT_ASSERT_VALUES_EQUAL(3, response->Record.GetMask()[0]);
        }
    }

    Y_UNIT_TEST(ShouldUseMostRecentCommitIdWhenHighCheckpointIdIsNotSet)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0, 1);
        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("cp1");

        partition.WriteBlocks(1, 1);

        partition.CreateCheckpoint("cp2");

        partition.WriteBlocks(2, 1);

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 3072),
                "cp1",
                "cp2",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(384, mask.size());
            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetMask()[0]);
        }

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 3072),
                "cp1",
                "",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(384, mask.size());
            UNIT_ASSERT_VALUES_EQUAL(6, response->Record.GetMask()[0]);
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyHandleStartBlockInChangedBlocksRequest)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0,1);
        partition.CreateCheckpoint("cp1");

        partition.WriteBlocks(0,1);
        partition.WriteBlocks(1024,1);
        partition.CreateCheckpoint("cp2");

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "cp1",
                "cp2",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(128, mask.size());
            UNIT_ASSERT_VALUES_EQUAL(1, mask[0]);
            AssertEqual(
                TVector<ui8>(127, 0),
                TVector<ui8>(mask.begin() + 1, mask.end())
            );
        }

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(1024, 1024),
                "cp1",
                "cp2",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(128, mask.size());
            UNIT_ASSERT_VALUES_EQUAL(1, mask[0]);
            AssertEqual(
                TVector<ui8>(127, 0),
                TVector<ui8>(mask.begin() + 1, mask.end())
            );
        }

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 2048),
                "cp1",
                "cp2",
                false);

            const auto& mask = response->Record.GetMask();
            UNIT_ASSERT_VALUES_EQUAL(256, mask.size());

            UNIT_ASSERT_VALUES_EQUAL(mask[0], 1);
            AssertEqual(
                TVector<ui8>(127, 0),
                TVector<ui8>(mask.begin() + 1, mask.begin() + 128)
            );

            UNIT_ASSERT_VALUES_EQUAL(mask[128], 1);
            AssertEqual(
                TVector<ui8>(127, 0),
                TVector<ui8>(mask.begin() + 129, mask.end())
            );
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyGetChangedBlocksForCheckpointWithoutData)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 2048);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto maskToString = [] (const ui8 maskValue) {
            TStringBuilder sb;
            bool foundNonZero = false;
            for (ui32 i = 8; i > 0; --i) {
                const int bit = !!(maskValue & (1ULL << (i - 1)));
                if (bit) {
                    foundNonZero = true;
                }
                if (foundNonZero) {
                    sb << bit;
                }
            }

            return sb;
        };

        auto checkChangedBlockMask = [&] (
            const TString& firstCheckpoint,
            const TString& secondCheckpoint,
            const ui8 maskValue)
        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                firstCheckpoint,
                secondCheckpoint,
                false);

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
            UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(
                maskToString(maskValue),
                maskToString(response->Record.GetMask()[0]));
        };

        partition.WriteBlocks(0, 1);
        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("cp1");

        partition.WriteBlocks(1, 2);
        partition.WriteBlocks(2, 2);

        partition.DeleteCheckpointData("cp1");
        partition.CreateCheckpoint("cp2");

        checkChangedBlockMask("cp1", "cp2", 0b00000110);

        partition.WriteBlocks(3, 3);
        partition.WriteBlocks(4, 3);
        partition.CreateCheckpoint("cp3", "", true);  // cp3 withoutData

        checkChangedBlockMask("cp1", "cp3", 0b00011110);
        checkChangedBlockMask("cp2", "cp3", 0b00011000);

        partition.WriteBlocks(4, 4);
        partition.WriteBlocks(5, 4);
        partition.WriteBlocks(2, 4);

        // block 4 has been overwritten (cp3 without data, don't hold block4)
        // block 2 also has been overwritten, but cp2 - with data, it holds block2
        checkChangedBlockMask("cp1", "cp3", 0b00001110);
        checkChangedBlockMask("cp2", "cp3", 0b00001000);

        partition.CreateCheckpoint("cp4", "", true);  // cp4 withoutData

        checkChangedBlockMask("cp1", "cp4", 0b00111110);
        checkChangedBlockMask("cp2", "cp4", 0b00111100);
        checkChangedBlockMask("cp3", "cp4", 0b00110100);
    }

    Y_UNIT_TEST(ShouldCorrectlyGetChangedBlocksForOverlayDisk)
    {
        TPartitionContent baseContent = {
        /*|      0      |     1     |     2 ... 5    |     6     |      7      |     8     |      9      |*/
            TBlob(1, 1) , TFresh(2) , TBlob(2, 3, 4) ,  TEmpty() , TBlob(1, 4) , TFresh(5) , TBlob(2, 6)
        };

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);

        auto& partition = *partitionWithRuntime.Partition;
        partition.WaitReady();

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "",
                "",
                false);

            UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(char(0b10111111), response->Record.GetMask()[0]);
            UNIT_ASSERT_VALUES_EQUAL(char(0b00000011), response->Record.GetMask()[1]);
        }
        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "",
                "",
                true);

            UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetMask()[0]);
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetMask()[1]);
        }

        partition.WriteBlocks(0, 1);
        partition.WriteBlocks(1, 1);
        partition.CreateCheckpoint("cp1");

        partition.WriteBlocks(1, 2);
        partition.WriteBlocks(2, 2);
        partition.CreateCheckpoint("cp2");

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "cp1",
                "cp2",
                false);

            UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(char(0b00000110), response->Record.GetMask()[0]);
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetMask()[1]);
        }
        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "",
                "cp2",
                false);

            UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(
                char(0b10111111),
                response->Record.GetMask()[0]
            );
            UNIT_ASSERT_VALUES_EQUAL(
                char(0b00000011),
                response->Record.GetMask()[1]
            );
        }
        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "",
                "cp1",
                true);

            UNIT_ASSERT_VALUES_EQUAL(128, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(char(0b00000011), response->Record.GetMask()[0]);
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetMask()[1]);
        }

    }

    Y_UNIT_TEST(ShouldCorrectlyGetChangedBlocksWhenRangeIsOutOfBounds)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), 10);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 1);
        partition.CreateCheckpoint("cp");

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::MakeClosedInterval(10, 1023),
                "",
                "cp",
                false);
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetMask().size());
        }

        {
            auto response = partition.GetChangedBlocks(
                TBlockRange32::WithLength(0, 1024),
                "",
                "cp",
                false);

            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetMask().size());
            UNIT_ASSERT_VALUES_EQUAL(
                char(0b00000110),
                response->Record.GetMask()[0]
            );
            UNIT_ASSERT_VALUES_EQUAL(
                char(0b00000000),
                response->Record.GetMask()[1]
            );
        }
    }

    Y_UNIT_TEST(ShouldRejectCompactionRequestsIfDataChannelsAreAlmostFull)
    {
        // smoke test: tests that the compaction mechanism checks partition state
        // detailed tests are located in part_state_ut.cpp
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc(StorageStateChanger(
            NKikimrBlobStorage::StatusDiskSpaceLightYellowMove |
            NKikimrBlobStorage::StatusDiskSpaceYellowStop));
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

        {
            auto response = partition.Compaction();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetError().GetCode());
        }

        ui32 flags = NKikimrBlobStorage::StatusDiskSpaceLightYellowMove |
            NKikimrBlobStorage::StatusDiskSpaceYellowStop;

        const auto badFlags = {
            NKikimrBlobStorage::StatusDiskSpaceLightOrange,
            NKikimrBlobStorage::StatusDiskSpacePreOrange,
            NKikimrBlobStorage::StatusDiskSpaceOrange,
            NKikimrBlobStorage::StatusDiskSpaceRed,
            NKikimrBlobStorage::StatusDiskSpaceBlack
        };

        for (const auto flag: badFlags) {
            flags |= flag;

            partition.RebootTablet();

            runtime->SetObserverFunc(StorageStateChanger(flags));
            partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

            auto request = partition.CreateCompactionRequest();
            partition.SendToPipe(std::move(request));

            auto response = partition.RecvResponse<TEvPartitionPrivate::TEvCompactionResponse>();
            UNIT_ASSERT_VALUES_EQUAL(E_BS_OUT_OF_SPACE, response->GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldReassignNonwritableTabletChannels)
    {
        const auto channelCount = 6;
        const auto groupCount = channelCount - DataChannelOffset;
        const auto reassignTimeout = TDuration::Minutes(1);

        TTestEnv env(0, 1, channelCount, groupCount);
        auto& runtime = env.GetRuntime();

        NMonitoring::TDynamicCountersPtr counters
            = new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto reassignCounter =
            counters->GetCounter("AppCriticalEvents/ReassignTablet", true);

        NProto::TStorageServiceConfig config;
        config.SetReassignRequestRetryTimeout(reassignTimeout.MilliSeconds());
        const auto tabletId = InitTestActorRuntime(
            env,
            runtime,
            channelCount,
            channelCount,
            config);

        TPartitionClient partition(runtime, 0, tabletId);
        partition.WaitReady();

        ui64 reassignedTabletId = 0;
        TVector<ui32> channels;
        ui32 ssflags = ui32(
            NKikimrBlobStorage::StatusDiskSpaceYellowStop |
            NKikimrBlobStorage::StatusDiskSpaceLightYellowMove);

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvHiveProxy::EvReassignTabletRequest: {
                        auto* msg = event->Get<TEvHiveProxy::TEvReassignTabletRequest>();
                        reassignedTabletId = msg->TabletId;
                        channels = msg->Channels;

                        break;
                    }
                }

                return StorageStateChanger(ssflags, env.GetGroupIds()[1])(event);
            }
        );

        // first request does not trigger a reassign event - data is written to
        // the first group
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));
        // second request succeeds but triggers a reassign event - yellow flag
        // is received in the response for this request
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

        UNIT_ASSERT_VALUES_EQUAL(1, reassignCounter->Val());

        UNIT_ASSERT_VALUES_EQUAL(tabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(1, channels.size());
        UNIT_ASSERT_VALUES_EQUAL(4, channels.front());

        reassignedTabletId = 0;
        channels.clear();

        {
            // third request doesn't trigger a reassign event because we can
            // still write (some data channels are not yellow yet)
            auto request = partition.CreateWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1024));
            partition.SendToPipe(std::move(request));

            auto response =
                partition.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                response->GetError().GetCode()
            );
        }

        // checking that a reassign request has not been sent
        UNIT_ASSERT_VALUES_EQUAL(1, reassignCounter->Val());

        UNIT_ASSERT_VALUES_EQUAL(0, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(0, channels.size());

        reassignedTabletId = 0;
        channels.clear();

        {
            // informing partition tablet that the first group is yellow
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({env.GetGroupIds()[0], env.GetGroupIds()[1]}),
                    TVector<ui32>({env.GetGroupIds()[0], env.GetGroupIds()[1]}),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        {
            auto request = partition.CreateWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1024));
            partition.SendToPipe(std::move(request));

            auto response =
                partition.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL(
                E_BS_OUT_OF_SPACE,
                response->GetError().GetCode()
            );
        }

        // this time no reassign request should have been sent because of the
        // ReassignRequestSentTs check in partition actor
        UNIT_ASSERT_VALUES_EQUAL(1, reassignCounter->Val());

        UNIT_ASSERT_VALUES_EQUAL(0, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(0, channels.size());

        runtime.AdvanceCurrentTime(reassignTimeout);

        {
            auto request = partition.CreateWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1024));
            partition.SendToPipe(std::move(request));

            auto response =
                partition.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL(
                E_BS_OUT_OF_SPACE,
                response->GetError().GetCode()
            );
        }

        // ReassignRequestRetryTimeout has passed - another reassign request
        // should've been sent
        UNIT_ASSERT_VALUES_EQUAL(2, reassignCounter->Val());

        UNIT_ASSERT_VALUES_EQUAL(tabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(5, channels.size());
        for (ui32 i = 0; i < channels.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(i, channels[i]);
        }

        partition.RebootTablet();
        ssflags = {};

        // no yellow channels => write request should succeed
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

        partition.RebootTablet();

        {
            // informing partition tablet that the first group is yellow
            auto request =
                std::make_unique<TEvTablet::TEvCheckBlobstorageStatusResult>(
                    TVector<ui32>({env.GetGroupIds()[0]}),
                    TVector<ui32>({env.GetGroupIds()[0]}),
                    TVector<ui32>()
                );
            partition.SendToPipe(std::move(request));
        }

        runtime.DispatchEvents({});

        {
            auto request = partition.CreateWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1024));
            partition.SendToPipe(std::move(request));

            auto response =
                partition.RecvResponse<TEvService::TEvWriteBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL(
                E_BS_OUT_OF_SPACE,
                response->GetError().GetCode()
            );
        }

        // checking that a reassign request has been sent
        UNIT_ASSERT_VALUES_EQUAL(3, reassignCounter->Val());

        UNIT_ASSERT_VALUES_EQUAL(tabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(4, channels.size());
        UNIT_ASSERT_VALUES_EQUAL(0, channels[0]);
        UNIT_ASSERT_VALUES_EQUAL(1, channels[1]);
        UNIT_ASSERT_VALUES_EQUAL(2, channels[2]);
        UNIT_ASSERT_VALUES_EQUAL(3, channels[3]);
    }

    Y_UNIT_TEST(ShouldReassignNonwritableTabletChannelsAgainAfterErrorFromHiveProxy)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        ui64 reassignedTabletId = 0;
        TVector<ui32> channels;
        ui32 ssflags = ui32(
            NKikimrBlobStorage::StatusDiskSpaceYellowStop |
            NKikimrBlobStorage::StatusDiskSpaceLightYellowMove);

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvHiveProxy::EvReassignTabletRequest: {
                        auto* msg = event->Get<TEvHiveProxy::TEvReassignTabletRequest>();
                        reassignedTabletId = msg->TabletId;
                        channels = msg->Channels;
                        auto response =
                            std::make_unique<TEvHiveProxy::TEvReassignTabletResponse>(
                                MakeError(E_REJECTED, "error")
                            );
                        runtime->Send(new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0, // flags
                            0
                        ), 0);

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return StorageStateChanger(ssflags)(event);
            }
        );

        // first request is successful since we don't know that our channels
        // are yellow yet
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

        // but upon EvPutResult we should find out that our channels are yellow
        // and should send a reassign request
        UNIT_ASSERT_VALUES_EQUAL(TestTabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(1, channels.size());
        UNIT_ASSERT_VALUES_EQUAL(3, channels.front());

        reassignedTabletId = 0;
        channels.clear();

        for (ui32 i = 0; i < 3; ++i) {
            {
                // other requests should fail
                auto request = partition.CreateWriteBlocksRequest(
                    TBlockRange32::WithLength(0, 1024));
                partition.SendToPipe(std::move(request));

                auto response =
                    partition.RecvResponse<TEvService::TEvWriteBlocksResponse>();
                UNIT_ASSERT_VALUES_EQUAL(
                    E_BS_OUT_OF_SPACE,
                    response->GetError().GetCode()
                );
            }

            // checking that a reassign request has been sent
            UNIT_ASSERT_VALUES_EQUAL(TestTabletId, reassignedTabletId);
            UNIT_ASSERT_VALUES_EQUAL(1, channels.size());
            UNIT_ASSERT_VALUES_EQUAL(3, channels.front());

            reassignedTabletId = 0;
            channels.clear();
        }
    }

    Y_UNIT_TEST(ShouldSendBackpressureReportsUponChannelColorChange)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        TBackpressureReport report;

        runtime->SetObserverFunc(
            [&report] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvBackpressureReport: {
                        report = *event->Get<TEvPartition::TEvBackpressureReport>();
                        break;
                    }
                }

                return StorageStateChanger(
                    NKikimrBlobStorage::StatusDiskSpaceLightYellowMove |
                    NKikimrBlobStorage::StatusDiskSpaceYellowStop)(event);
            }
        );

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));

        UNIT_ASSERT(report.DiskSpaceScore > 0);
    }

    Y_UNIT_TEST(ShouldSendBackpressureReportsRegularly)
    {
        const auto blockCount = 1000;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        TBackpressureReport report;
        bool reportUpdated = false;

        runtime->SetObserverFunc(
            [&report, &reportUpdated] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvBackpressureReport: {
                        report = *event->Get<TEvPartition::TEvBackpressureReport>();
                        reportUpdated = true;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        for (int i = 0; i < 200; ++i) {
            partition.WriteBlocks(i, i);
        }

        // Manually sending TEvSendBackpressureReport here
        // In real scenarios TPartitionActor will schedule this event
        // upon executor activation
        reportUpdated = false;
        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvSendBackpressureReport>()
        );

        runtime->DispatchEvents({}, TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(true, reportUpdated);
        UNIT_ASSERT_DOUBLES_EQUAL(3.5, report.FreshIndexScore, 1e-5);
    }

    Y_UNIT_TEST(ShouldRejectRequestsInProgressOnTabletDeath)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == TEvPartitionCommonPrivate::EvWriteBlobResponse) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1024));

        // wait for background operations completion
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        // kill tablet
        partition.RebootTablet();

        auto response = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT_C(response->GetStatus() == E_REJECTED, response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldReportNumberOfNonEmptyRangesInVolumeStats)
    {
        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, 4096 * MaxBlocksCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        for (ui32 g = 0; g < 4; ++g) {
            partition.WriteBlocks(g * MaxBlocksCount * MaxBlocksCount, 1);
        }

        partition.Flush();

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(4, stats.GetNonEmptyRangeCount());
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlocksRequestWithInvalidCheckpointId)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const TString validCheckpoint = "0";
        partition.CreateCheckpoint(validCheckpoint);

        const auto range = TBlockRange32::WithLength(0, 1);
        partition.DescribeBlocks(range, validCheckpoint);

        {
            const TString invalidCheckpoint = "1";
            auto request =
                partition.CreateDescribeBlocksRequest(range, invalidCheckpoint);
            partition.SendToPipe(std::move(request));
            auto response =
                partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_NOT_FOUND);
        }
    }

    Y_UNIT_TEST(ShouldForbidDescribeBlocksWithEmptyRange)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            auto request = partition.CreateDescribeBlocksRequest(0, 0);
            partition.SendToPipe(std::move(request));
            auto response =
                partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_ARGUMENT);
        }
    }

    Y_UNIT_TEST(DescribeBlocksIsNotImplementedForOverlayDisks)
    {
        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2);

        auto& partition = *partitionWithRuntime.Partition;
        partition.WaitReady();

        {
            auto request = partition.CreateDescribeBlocksRequest(0, 0);
            partition.SendToPipe(std::move(request));
            auto response =
                partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == E_NOT_IMPLEMENTED);
        }
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlocksRequestWithOutOfBoundsRange)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 11), char(1));

        {
            const auto range =
                TBlockRange32::MakeClosedInterval(Max<ui32>() - 1, Max<ui32>());
            auto request = partition.CreateDescribeBlocksRequest(range);
            partition.SendToPipe(std::move(request));
            auto response =
                partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
            UNIT_ASSERT(response->GetStatus() == S_OK);
            UNIT_ASSERT(response->Record.FreshBlockRangesSize() == 0);
            UNIT_ASSERT(response->Record.BlobPiecesSize() == 0);
        }
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlocksRequestWhenBlocksAreFresh)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(1, 11);
        partition.WriteBlocks(range, char(1));

        const TString checkpoint = "0";
        partition.CreateCheckpoint(checkpoint);

        {
            auto response = partition.DescribeBlocks(range, checkpoint);
            TString actualContent;
            TVector<TBlockRange32> actualRanges;

            auto extractContent = [&]() {
                const auto& message = response->Record;
                for (size_t i = 0; i < message.FreshBlockRangesSize(); ++i) {
                    const auto& freshRange = message.GetFreshBlockRanges(i);
                    actualContent += freshRange.GetBlocksContent();
                    actualRanges.push_back(
                        TBlockRange32::WithLength(
                            freshRange.GetStartIndex(),
                            freshRange.GetBlocksCount()));
                 }
            };

            extractContent();
            TString expectedContent = GetBlocksContent(char(1), range.Size());
            UNIT_ASSERT_VALUES_EQUAL(expectedContent, actualContent);
            CheckRangesArePartition(actualRanges, range);

            response = partition.DescribeBlocks(0, Max<ui32>(), checkpoint);
            actualContent = {};
            actualRanges = {};

            extractContent();
            expectedContent = GetBlocksContent(char(1), range.Size());
            UNIT_ASSERT_VALUES_EQUAL(expectedContent, actualContent);
            CheckRangesArePartition(actualRanges, range);
        }
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlocksRequestWithOneBlob)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range1 = TBlockRange32::WithLength(11, 11);
        partition.WriteBlocks(range1, char(1));
        const auto range2 = TBlockRange32::WithLength(33, 22);
        partition.WriteBlocks(range2, char(1));
        partition.Flush();

        {
            const auto response =
                partition.DescribeBlocks(TBlockRange32::WithLength(0, 101));
            const auto& message = response->Record;
            // Expect that all data is contained in one blob.
            UNIT_ASSERT_VALUES_EQUAL(1, message.BlobPiecesSize());

            const auto& blobPiece = message.GetBlobPieces(0);
            UNIT_ASSERT(blobPiece.HasNotCompressedMarker());
            UNIT_ASSERT_VALUES_EQUAL(2, blobPiece.RangesSize());
            const auto& r1 = blobPiece.GetRanges(0);
            const auto& r2 = blobPiece.GetRanges(1);

            UNIT_ASSERT_VALUES_EQUAL(0, r1.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(range1.Start, r1.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(range1.Size(), r1.GetBlocksCount());

            UNIT_ASSERT_VALUES_EQUAL(range1.Size(), r2.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(range2.Start, r2.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(range2.Size(), r2.GetBlocksCount());

            TVector<ui16> blobOffsets;
            for (size_t i = 0; i < r1.GetBlocksCount(); ++i) {
                blobOffsets.push_back(r1.GetBlobOffset() + i);
            }
            for (size_t i = 0; i < r2.GetBlocksCount(); ++i) {
                blobOffsets.push_back(r2.GetBlobOffset() + i);
            }

            {
                TVector<TString> blocks;
                auto sglist = ResizeBlocks(
                    blocks,
                    range1.Size() + range2.Size(),
                    TString(DefaultBlockSize, char(0)));

                const auto blobId =
                    LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId());
                const auto group = blobPiece.GetBSGroupId();
                const auto response =
                    partition.ReadBlob(blobId, group, blobOffsets, sglist);

                for (size_t i = 0; i < sglist.size(); ++i) {
                    const auto block = sglist[i].AsStringBuf();
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        GetBlockContent(
                            char(1)),
                            block,
                            "during iteration #" << i);
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldRespondToDescribeBlocksRequestWithDenseBlobs)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0, char(1));
        partition.WriteBlocks(1, char(1));
        partition.WriteBlocks(2, char(1));
        partition.Flush();
        partition.WriteBlocks(3, char(2));
        partition.WriteBlocks(4, char(2));
        partition.WriteBlocks(5, char(2));
        partition.Flush();

        {
            const auto response = partition.DescribeBlocks(
                TBlockRange32::MakeClosedInterval(1, 4));
            const auto& message = response->Record;
            UNIT_ASSERT_VALUES_EQUAL(2, message.BlobPiecesSize());

            const auto& blobPiece1 = message.GetBlobPieces(0);
            UNIT_ASSERT_VALUES_EQUAL(1, blobPiece1.RangesSize());
            const auto& r1_2 = blobPiece1.GetRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(1, r1_2.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(1, r1_2.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(2, r1_2.GetBlocksCount());
            const auto blobId1 =
                LogoBlobIDFromLogoBlobID(blobPiece1.GetBlobId());
            const auto group1 = blobPiece1.GetBSGroupId();

            const auto& blobPiece2 = message.GetBlobPieces(1);
            UNIT_ASSERT_VALUES_EQUAL(1, blobPiece2.RangesSize());
            const auto& r3_5 = blobPiece2.GetRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(0, r3_5.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(3, r3_5.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(2, r3_5.GetBlocksCount());
            const auto blobId2 =
                LogoBlobIDFromLogoBlobID(blobPiece2.GetBlobId());
            const auto group2 = blobPiece2.GetBSGroupId();

            for (ui16 i = 0; i < 2; ++i) {
                const TVector<ui16> offsets = {i};
                {
                    TVector<TString> blocks;
                    auto sglist = ResizeBlocks(blocks, 1, TString(DefaultBlockSize, char(0)));
                    const auto response =
                        partition.ReadBlob(blobId1, group1, offsets, sglist);
                    UNIT_ASSERT_VALUES_EQUAL(
                        GetBlockContent(char(1)),
                        sglist[0].AsStringBuf()
                    );
                }

                {
                    TVector<TString> blocks;
                    auto sglist = ResizeBlocks(blocks, 1, TString(DefaultBlockSize, char(0)));
                    const auto response =
                        partition.ReadBlob(blobId2, group2, offsets, sglist);
                    UNIT_ASSERT_VALUES_EQUAL(
                        GetBlockContent(char(2)),
                        sglist[0].AsStringBuf()
                    );
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldRespondToDescribeBlocksRequestWithSparseBlobs)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0, char(1));
        partition.WriteBlocks(2, char(1));
        partition.Flush();
        partition.WriteBlocks(4, char(2));
        partition.WriteBlocks(6, char(2));
        partition.Flush();

        {
            const auto response =
                partition.DescribeBlocks(TBlockRange32::WithLength(0, 7));
            const auto& message = response->Record;
            UNIT_ASSERT_VALUES_EQUAL(2, message.BlobPiecesSize());

            const auto& blobPiece1 = message.GetBlobPieces(0);
            UNIT_ASSERT_VALUES_EQUAL(2, blobPiece1.RangesSize());
            const auto& r0 = blobPiece1.GetRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(0, r0.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(0, r0.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(1, r0.GetBlocksCount());
            const auto& r1 = blobPiece1.GetRanges(1);
            UNIT_ASSERT_VALUES_EQUAL(1, r1.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(2, r1.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(1, r1.GetBlocksCount());
            const auto blobId1 =
                LogoBlobIDFromLogoBlobID(blobPiece1.GetBlobId());
            const auto group1 = blobPiece1.GetBSGroupId();

            const auto& blobPiece2 = message.GetBlobPieces(1);
            UNIT_ASSERT_VALUES_EQUAL(2, blobPiece2.RangesSize());
            const auto& r4 = blobPiece2.GetRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(0, r4.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(4, r4.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(1, r4.GetBlocksCount());
            const auto& r6 = blobPiece2.GetRanges(1);
            UNIT_ASSERT_VALUES_EQUAL(1, r6.GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(6, r6.GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(1, r6.GetBlocksCount());
            const auto blobId2 =
                LogoBlobIDFromLogoBlobID(blobPiece2.GetBlobId());
            const auto group2 = blobPiece2.GetBSGroupId();

            for (ui16 i = 0; i < 1; ++i) {
                const TVector<ui16> offsets = {i};
                {
                    TVector<TString> blocks;
                    auto sglist = ResizeBlocks(blocks, 1, TString(DefaultBlockSize, char(0)));
                    const auto response =
                        partition.ReadBlob(blobId1, group1, offsets, sglist);
                    UNIT_ASSERT_VALUES_EQUAL(
                        GetBlockContent(char(1)),
                        sglist[0].AsStringBuf()
                    );
                }

                {
                    TVector<TString> blocks;
                    auto sglist = ResizeBlocks(blocks, 1, TString(DefaultBlockSize, char(0)));
                    const auto response =
                        partition.ReadBlob(blobId2, group2, offsets, sglist);
                    UNIT_ASSERT_VALUES_EQUAL(
                        GetBlockContent(char(2)),
                        sglist[0].AsStringBuf()
                    );
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldReturnExactlyOneVersionOfEachBlockInDescribeBlocksResponse) {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // Without fresh blocks.
        partition.WriteBlocks(0, char(1));
        partition.Flush();
        partition.CreateCheckpoint("checkpoint1");
        partition.WriteBlocks(0, char(2));
        partition.Flush();
        {
            const auto response =
                partition.DescribeBlocks(TBlockRange32::MakeOneBlock(0));
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.FreshBlockRangesSize());

            UNIT_ASSERT_VALUES_EQUAL(1, response->Record.BlobPiecesSize());
            const auto& blobPiece = response->Record.GetBlobPieces(0);
            UNIT_ASSERT_VALUES_EQUAL(1, blobPiece.RangesSize());
            UNIT_ASSERT_VALUES_EQUAL(0, blobPiece.GetRanges(0).GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(0, blobPiece.GetRanges(0).GetBlockIndex());

            const auto blobId = LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId());
            const auto group = blobPiece.GetBSGroupId();
            {
                TVector<TString> blocks;
                auto sglist = ResizeBlocks(blocks, 1, TString(DefaultBlockSize, char(0)));
                const auto response = partition.ReadBlob(blobId, group, TVector<ui16>{0}, sglist);
                UNIT_ASSERT_VALUES_EQUAL(
                    GetBlockContent(char(2)),
                    sglist[0].AsStringBuf()
                );
            }
        }

        // With fresh blocks.
        partition.WriteBlocks(0, char(3));
        partition.CreateCheckpoint("checkpoint2");
        partition.WriteBlocks(0, char(4));
        {
            const auto response =
                partition.DescribeBlocks(TBlockRange32::MakeOneBlock(0));
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.BlobPiecesSize());

            UNIT_ASSERT_VALUES_EQUAL(1, response->Record.FreshBlockRangesSize());
            const auto& freshBlockRange = response->Record.GetFreshBlockRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(1, freshBlockRange.GetBlocksCount());

            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(char(4)),
                freshBlockRange.GetBlocksContent()
            );
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyCopyUsedBlocksCountForOverlayDisk)
    {
        ui32 blockCount =  1024 * 1024 * 1024;
        ui32 usedBlocksCount = 0;

        TPartitionContent baseContent;
        for (size_t i = 0; i < blockCount/4; i += 50) {
            baseContent.push_back(TBlob(i, 0, 49));
            usedBlocksCount += 49;
            baseContent.push_back(TEmpty());
        }

        auto partitionWithRuntime = SetupOverlayPartition(
            TestTabletId,
            TestTabletId2,
            baseContent,
            {},
            DefaultBlockSize,
            blockCount,
            DefaultConfig());

        auto& partition = *partitionWithRuntime.Partition;

        auto response = partition.StatPartition();
        auto stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            usedBlocksCount,
            stats.GetLogicalUsedBlocksCount()
        );
    }

    Y_UNIT_TEST(ShouldCorrectlyCalculateLogicalUsedBlocksCountForOverlayDisk)
    {
        ui32 blockCount = 1024 * 128;
        TPartitionContent baseContent;
        for (size_t i = 0; i < 100; ++i) {
            baseContent.push_back(TEmpty());
        }
        for (size_t i = 100; i < 2048 + 100; ++i) {
            baseContent.push_back(TBlob(i, 1));
        }
        for (size_t i = 0; i < 100; ++i) {
            baseContent.push_back(TEmpty());
        }

        auto partitionWithRuntime = SetupOverlayPartition(
            TestTabletId,
            TestTabletId2,
            baseContent,
            {},
            DefaultBlockSize,
            blockCount,
            DefaultConfig());

        auto& partition = *partitionWithRuntime.Partition;

        partition.WriteBlocks(
            TBlockRange32::WithLength(1024 * 4, 2049),
            1);   // +2049
        partition.ZeroBlocks(TBlockRange32::WithLength(1024 * 5, 11));   // -11
        partition.ZeroBlocks(
            TBlockRange32::WithLength(1024 * 10, 1025));   // -0
        partition.WriteBlocks(
            TBlockRange32::WithLength(1024 * 4, 11),
            1);   // +0
        partition.WriteBlocks(
            TBlockRange32::WithLength(1024 * 3, 11),
            1);   // +11

        ui64 expectedUsedBlocksCount = 2048 + 1 - 11 + 11;
        ui64 expectedLogicalUsedBlocksCount = 2048 + expectedUsedBlocksCount;

        auto response = partition.StatPartition();
        auto stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(
            expectedUsedBlocksCount,
            stats.GetUsedBlocksCount()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            expectedLogicalUsedBlocksCount,
            stats.GetLogicalUsedBlocksCount()
        );

        partition.RebootTablet();

        response = partition.StatPartition();
        stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(
            expectedUsedBlocksCount,
            stats.GetUsedBlocksCount()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            expectedLogicalUsedBlocksCount,
            stats.GetLogicalUsedBlocksCount()
        );

        // range [100-200) is zero on overlay disk, but non zero on base disk
        partition.ZeroBlocks(TBlockRange32::WithLength(100, 100));

        response = partition.StatPartition();
        stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(
            expectedUsedBlocksCount,
            stats.GetUsedBlocksCount()
        );
        UNIT_ASSERT_VALUES_EQUAL(
            expectedLogicalUsedBlocksCount - 100,
            stats.GetLogicalUsedBlocksCount()
        );
    }

    // NBS-3934
    Y_UNIT_TEST(ShouldNotCrashWithMalformedUnicodeCharacterInGetUsedBlocksResponse)
    {
        TPartitionContent baseContent;

        // malformed utf-8 character
        auto c = 0xa9;
        while (c != 0) {
            if (c & 1) {
                baseContent.push_back(TBlob(0, 0));
            } else {
                baseContent.push_back(TEmpty());
            }

            c >>= 1;
        }

        auto partitionWithRuntime = SetupOverlayPartition(
            TestTabletId,
            TestTabletId2,
            baseContent);

        auto& partition = *partitionWithRuntime.Partition;
        auto response = partition.StatPartition();
        auto stats = response->Record.GetStats();

        UNIT_ASSERT_VALUES_EQUAL(4, stats.GetLogicalUsedBlocksCount());
    }

    Y_UNIT_TEST(ShouldReadBlocksFromBaseDisk)
    {
        TPartitionContent baseContent = {
            TBlob(1, 1),      // block 0
            TFresh(2),        // block 1
            TBlob(2, 3, 4),   // blocks 2..5
            TEmpty(),         // block 6
            TBlob(1, 4),      // block 7
            TFresh(5),        // block 8
            TBlob(2, 8),      // block 9
        };
        auto bitmap = CreateBitmap(10);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;
        auto& runtime = *partitionWithRuntime.Runtime;

        auto response = partition.ReadBlocks(TBlockRange32::WithLength(0, 10));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent(baseContent), GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

        const auto evStats = TEvStatsService::EvVolumePartCounters;

        ui32 externalBlobReads = 0;
        ui32 externalBlobBytes = 0;
        auto obs = [&] (TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == evStats) {
                    auto* msg =
                        event->Get<TEvStatsService::TEvVolumePartCounters>();

                    const auto& readBlobCounters =
                        msg->DiskCounters->RequestCounters.ReadBlob;
                    externalBlobReads = readBlobCounters.ExternalCount;
                    externalBlobBytes = readBlobCounters.ExternalRequestBytes;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            };

        runtime.SetObserverFunc(obs);

        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(evStats);
            runtime.DispatchEvents(options);
        }

        UNIT_ASSERT_VALUES_EQUAL(2, externalBlobReads);
        UNIT_ASSERT_VALUES_EQUAL(7 * DefaultBlockSize, externalBlobBytes);
    }

    Y_UNIT_TEST(ShouldReadBlocksFromOverlayDisk)
    {
        TPartitionContent baseContent = {
            TBlob(1, 1), TFresh(2), TBlob(2, 3)
        };
        auto bitmap = CreateBitmap(3);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        const auto range = TBlockRange32::WithLength(0, baseContent.size());

        partition.WriteBlocks(range, char(2));
        MarkWrittenBlocks(bitmap, range);

        partition.Flush();

        auto response = partition.ReadBlocks(range);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent(char(2), range.Size()),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldReadBlocksFromOverlayDiskWhenRangeOverlapsWithBaseDisk)
    {
        TPartitionContent baseContent = {
        /*|      0      |     1     |      2      |     3     |      4      |     5     |      6      |*/
            TBlob(1, 1) , TFresh(1) , TBlob(2, 2) ,  TEmpty() , TBlob(3, 3) , TFresh(3) , TBlob(4, 3)
        };
        auto bitmap = CreateBitmap(7);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        auto writeRange = TBlockRange32::MakeClosedInterval(2, 4);
        partition.WriteBlocks(writeRange, char(4));
        MarkWrittenBlocks(bitmap, writeRange);

        partition.Flush();

        auto response = partition.ReadBlocks(TBlockRange32::WithLength(0, 7));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent(char(1), 2) +
            GetBlocksContent(char(4), 3) +
            GetBlocksContent(char(3), 2),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldNotReadBlocksFromBaseDiskWhenTheyAreZeroedInOverlayDisk)
    {
        TPartitionContent baseContent = {
            TBlob(1, 1), TBlob(1, 2), TBlob(1, 3)
        };
        auto bitmap = CreateBitmap(3);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        const auto range = TBlockRange32::WithLength(0, baseContent.size());

        partition.ZeroBlocks(range);

        partition.Flush();

        auto response = partition.ReadBlocks(range);

        UNIT_ASSERT_VALUES_EQUAL(TString(), GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldReadBlocksWithBaseDiskAndComplexRanges)
    {
        TPartitionContent baseContent = {
        /*|     0    |      1      |     2     |     3     |     4    |     5    |      6      |     7     |     8    |*/
            TEmpty() , TBlob(1, 1) , TFresh(2) ,  TEmpty() , TEmpty() , TEmpty() , TBlob(2, 3) , TFresh(4) , TEmpty()
        };
        auto bitmap = CreateBitmap(9);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        auto writeRange1 = TBlockRange32::MakeClosedInterval(2, 3);
        partition.WriteBlocks(writeRange1, char(5));
        MarkWrittenBlocks(bitmap, writeRange1);

        auto writeRange2 = TBlockRange32::MakeClosedInterval(5, 6);
        partition.WriteBlocks(writeRange2, char(6));
        MarkWrittenBlocks(bitmap, writeRange2);

        partition.Flush();

        auto response = partition.ReadBlocks(TBlockRange32::WithLength(0, 9));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent(char(0), 1) +
            GetBlocksContent(char(1), 1) +
            GetBlocksContent(char(5), 2) +
            GetBlocksContent(char(0), 1) +
            GetBlocksContent(char(6), 2) +
            GetBlocksContent(char(4), 1) +
            GetBlocksContent(char(0), 1),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldReadBlocksAfterCompactionOfOverlayDisk1)
    {
        TPartitionContent baseContent = { TBlob(1, 1) };
        auto bitmap = CreateBitmap(1);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        // Write 1023 blocks (4MB minus 4KB). After compaction, we have one
        // merged blob written.
        // It's a tricky situation because one block (at 0 index) is missing in
        // overlay disk and therefore this block should be read from base disk.
        auto writeRange = TBlockRange32::MakeClosedInterval(1, 1023);
        partition.WriteBlocks(writeRange, char(2));
        MarkWrittenBlocks(bitmap, writeRange);

        partition.Compaction();

        auto response = partition.ReadBlocks(TBlockRange32::WithLength(0, 1024));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(char(1)) +
            GetBlocksContent(char(2), 1023),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldReadBlocksAfterCompactionOfOverlayDisk2)
    {
        TPartitionContent baseContent;
        for (size_t i = 0; i < 1000; ++i) {
            baseContent.push_back(TEmpty());
        }
        for (size_t i = 1000; i < 1024; ++i) {
            baseContent.push_back(TBlob(i, 1));
        }
        auto bitmap = CreateBitmap(1024);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        // Write 1000 blocks. After compaction, we have one merged blob written.
        // It's a tricky situation because some blocks (in [1000..1023] range)
        // are missing in overlay disk and therefore these blocks should be read
        // from base disk.
        auto writeRange = TBlockRange32::WithLength(0, 1000);
        partition.WriteBlocks(writeRange, char(2));
        MarkWrittenBlocks(bitmap, writeRange);

        partition.Compaction();

        auto response = partition.ReadBlocks(TBlockRange32::WithLength(0, 1024));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent(char(2), 1000) +
            GetBlocksContent(char(1), 24),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), char(3));
        partition.Compaction();
        partition.Cleanup();
        partition.CollectGarbage();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Other blobs should be collected.
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldReadBlocksAfterZeroBlocksAndCompactionOfOverlayDisk)
    {
        TPartitionContent baseContent = { TBlob(1, 1) };
        auto bitmap = CreateBitmap(1);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        // Zero 1023 blocks. After compaction, we have one merged zero blob
        // written. It's a tricky situation because one block (at 0 index) is
        // missed in overlay disk and therefore this block should be read from
        // base disk.
        auto zeroRange = TBlockRange32::MakeClosedInterval(1, 1023);
        partition.ZeroBlocks(zeroRange);
        MarkZeroedBlocks(bitmap, zeroRange);

        partition.Compaction();

        auto response =
            partition.ReadBlocks(TBlockRange32::WithLength(0, 1024));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(char(1)) +
            GetBlocksContent(char(0), 1023),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldNotKillTabletWhenFailedToReadBlobFromBaseDisk)
    {
        TPartitionContent baseContent = { TBlob(1, 1) };

        const auto baseTabletId = TestTabletId2;

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, baseTabletId, baseContent);
        auto& partition = *partitionWithRuntime.Partition;
        auto& runtime = *partitionWithRuntime.Runtime;

        int pillCount = 0;

        const auto eventHandler =
            [&] (const TEvBlobStorage::TEvGet::TPtr& ev) {
                bool result = false;

                auto& msg = *ev->Get();

                auto response = std::make_unique<TEvBlobStorage::TEvGetResult>(
                    NKikimrProto::ERROR,
                    msg.QuerySize,
                    0);  // groupId

                for (ui32 i = 0; i < msg.QuerySize; ++i) {
                    const auto& q = msg.Queries[i];
                    const auto& blobId = q.Id;

                    if (blobId.TabletID() == baseTabletId) {
                        result = true;
                    }
                }

                if (result) {
                    runtime.Schedule(
                        new IEventHandle(
                            ev->Sender,
                            ev->Recipient,
                            response.release(),
                            0,
                            ev->Cookie),
                        TDuration());
                }

                return result;
            };

        runtime.SetEventFilter(
            [eventHandler] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                bool handled = false;

                const auto wrapped =
                    [&] (const auto& ev) {
                        handled = eventHandler(ev);
                    };

                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvBlobStorage::TEvGet, wrapped);
                }
                return handled;
           });

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvents::TSystem::PoisonPill: {
                        ++pillCount;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.SendReadBlocksRequest(0);

        auto response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT(FAILED(response->GetStatus()));

        UNIT_ASSERT_VALUES_EQUAL(0, pillCount);
    }

    Y_UNIT_TEST(ShouldReadBlocksWhenBaseBlobHasGreaterChannel)
    {
        const ui32 overlayTabletChannelsCount = 254;
        const ui32 baseBlobChannel = overlayTabletChannelsCount + 1;

        TPartitionContent baseContent = {
            TBlob(1, 1, 1, baseBlobChannel)
        };
        auto bitmap = CreateBitmap(1);

        auto partitionWithRuntime =
            SetupOverlayPartition(
                TestTabletId,
                TestTabletId2,
                baseContent,
                overlayTabletChannelsCount);
        auto& partition = *partitionWithRuntime.Partition;

        auto response = partition.ReadBlocks(0);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(char(1)),
            GetBlocksContent(response));
        UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));
    }

    Y_UNIT_TEST(ShouldSendBlocksCountToReadInDescribeBlocksRequest)
    {
        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, {});
        auto& partition = *partitionWithRuntime.Partition;
        auto& runtime = *partitionWithRuntime.Runtime;

        partition.WriteBlocks(4, 1);
        partition.WriteBlocks(5, 1);

        int describeBlocksCount = 0;

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvVolume::EvDescribeBlocksRequest: {
                        auto* msg = event->Get<TEvVolume::TEvDescribeBlocksRequest>();
                        auto& record = msg->Record;
                        UNIT_ASSERT_VALUES_EQUAL(
                            7,
                            record.GetBlocksCountToRead()
                        );
                        ++describeBlocksCount;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.ReadBlocks(TBlockRange32::WithLength(0, 9));
        UNIT_ASSERT_VALUES_EQUAL(1, describeBlocksCount);
    }

    Y_UNIT_TEST(ShouldGetUsedBlocks)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 2), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(2048, 2), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(1024 * 10, 1025), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(1024 * 512, 1025), 1);

        ui64 expected = 1024 + 2 + 1024 + 1 + 1024 + 1;

        auto response1 = partition.GetUsedBlocks();
        UNIT_ASSERT(SUCCEEDED(response1->GetStatus()));

        TCompressedBitmap bitmap(blockCount);

        for (const auto& block : response1->Record.GetUsedBlocks()) {
            bitmap.Merge(TCompressedBitmap::TSerializedChunk{
                block.GetChunkIdx(),
                block.GetData()
            });
        }

        UNIT_ASSERT_EQUAL(expected, bitmap.Count());
    }

    Y_UNIT_TEST(ShouldFailReadBlocksWhenSglistHolderIsDestroyed) {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(0, 1);

        // Test with fresh blocks.
        {
            TGuardedSgList sglist(TSgList{{}});
            sglist.Close();
            partition.SendReadBlocksLocalRequest(0, sglist);

            auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        partition.Flush();

        // Test with blob.
        {
            TGuardedSgList sglist(TSgList{{}});
            sglist.Close();
            partition.SendReadBlocksLocalRequest(0, sglist);

            auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldReturnErrorWhenReadingFromUnknownCheckpoint)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.SendReadBlocksRequest(TBlockRange32::MakeOneBlock(0), "unknown");

        auto response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT(FAILED(response->GetStatus()));
    }

    Y_UNIT_TEST(ShouldUseWriteBlobThreshold)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        config.SetWriteBlobThresholdSSD(128_KB);
        TTestPartitionInfo testPartitionInfo;

        const auto mediaKinds = {
            NCloud::NProto::STORAGE_MEDIA_HDD,
            NCloud::NProto::STORAGE_MEDIA_HYBRID
        };

        for (auto mediaKind: mediaKinds) {
            testPartitionInfo.MediaKind = mediaKind;
            auto runtime = PrepareTestActorRuntime(
                config,
                1024,
                {},
                testPartitionInfo,
                {},
                EStorageAccessMode::Default
            );

            TPartitionClient partition(*runtime);
            partition.WaitReady();

            partition.WriteBlocks(TBlockRange32::WithLength(0, 255));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(255, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            }

            partition.WriteBlocks(TBlockRange32::WithLength(0, 256));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(255, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(256, stats.GetMergedBlocksCount());
            }

            partition.ZeroBlocks(TBlockRange32::WithLength(0, 255));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(255, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(256, stats.GetMergedBlocksCount());
            }

            partition.ZeroBlocks(TBlockRange32::WithLength(0, 256));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(255, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(256, stats.GetMergedBlocksCount());
            }
        }

        {
            testPartitionInfo.MediaKind = NCloud::NProto::STORAGE_MEDIA_SSD;
            auto runtime = PrepareTestActorRuntime(
                config,
                1024,
                {},
                testPartitionInfo,
                {},
                EStorageAccessMode::Default
            );

            TPartitionClient partition(*runtime);
            partition.WaitReady();

            partition.WriteBlocks(TBlockRange32::WithLength(0, 31));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(31, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            }

            partition.WriteBlocks(TBlockRange32::WithLength(0, 32));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(31, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(32, stats.GetMergedBlocksCount());
            }

            partition.ZeroBlocks(TBlockRange32::WithLength(0, 31));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(31, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(32, stats.GetMergedBlocksCount());
            }

            partition.ZeroBlocks(TBlockRange32::WithLength(0, 32));

            {
                auto response = partition.StatPartition();
                const auto& stats = response->Record.GetStats();
                UNIT_ASSERT_VALUES_EQUAL(31, stats.GetFreshBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
                UNIT_ASSERT_VALUES_EQUAL(32, stats.GetMergedBlocksCount());
            }
        }
    }

    Y_UNIT_TEST(ShouldProperlyProcessDeletionMarkers)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));
        partition.ZeroBlocks(TBlockRange32::WithLength(0, 1024));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(1024, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1024, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
        }

        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }

        partition.WriteBlocks(TBlockRange32::WithLength(0, 100));
        partition.ZeroBlocks(TBlockRange32::WithLength(0, 100));
        partition.Flush();
        partition.Flush();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }

        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldHandleHttpCollectGarbage)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto createResponse = partition.RemoteHttpInfo(
            BuildRemoteHttpQuery(TestTabletId, {{"action","collectGarbage"}}),
            HTTP_METHOD::HTTP_METHOD_POST);

        UNIT_ASSERT_C(
            createResponse->Html.Contains("Operation successfully completed"),
            true
        );
    }

    Y_UNIT_TEST(ShouldFailsHttpGetCollectGarbage)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto createResponse = partition.RemoteHttpInfo(
            BuildRemoteHttpQuery(TestTabletId, {{"action","collectGarbage"}}));

        UNIT_ASSERT_C(createResponse->Html.Contains("Wrong HTTP method"), true);
    }

    Y_UNIT_TEST(ShouldFailHttpCollectGarbageOnTabletRestart)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        bool patchRequest = true;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == TEvPartitionPrivate::EvCollectGarbageRequest) {
                    if (patchRequest) {
                        patchRequest = false;
                        auto request = std::make_unique<TEvPartitionPrivate::TEvCollectGarbageRequest>();
                        SendUndeliverableRequest(*runtime, event, std::move(request));
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto httpResponse = partition.RemoteHttpInfo(
            BuildRemoteHttpQuery(TestTabletId, {{"action","collectGarbage"}}),
            HTTP_METHOD::HTTP_METHOD_POST);

        UNIT_ASSERT_C(httpResponse->Html.Contains("tablet is shutting down"), true);
    }

    Y_UNIT_TEST(ShouldDrain)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // drain before any requests should work
        partition.Drain();

        partition.WriteBlocks(TBlockRange32::MakeOneBlock(0));       // fresh
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024));   // blob
        partition.ZeroBlocks(TBlockRange32::MakeOneBlock(0));        // fresh
        partition.ZeroBlocks(TBlockRange32::WithLength(0, 1024));    // blob

        // drain after some requests have completed should work
        partition.Drain();

        TDeque<std::unique_ptr<IEventHandle>> evPutRequests;
        bool intercept = true;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                if (intercept) {
                    switch (event->GetTypeRewrite()) {
                        case TEvBlobStorage::EvPutResult: {
                            evPutRequests.emplace_back(event.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        auto test = [&] (TString testName, bool isWrite)
        {
            runtime->DispatchEvents({}, TDuration::Seconds(1));

            // sending this request after DispatchEvents because our pipe client
            // reconnects from time to time and thus fifo guarantee for
            // zero/write -> drain is broken => we need to ensure the correct
            // order (zero/write, then drain) in our test scenario
            partition.SendDrainRequest();

            UNIT_ASSERT_C(
                evPutRequests.size(),
                TStringBuilder() << testName << ": intercepted EvPut requests"
            );

            auto evList = runtime->CaptureEvents();
            for (auto& ev: evList) {
                UNIT_ASSERT_C(
                    ev->GetTypeRewrite() != TEvPartition::EvDrainResponse,
                    TStringBuilder() << testName << ": check no drain response"
                );
            }
            runtime->PushEventsFront(evList);

            intercept = false;

            for (auto& request: evPutRequests) {
                runtime->Send(request.release());
            }

            evPutRequests.clear();

            runtime->DispatchEvents({}, TDuration::Seconds(1));

            if (isWrite) {
                {
                    auto response = partition.RecvWriteBlocksResponse();
                    UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
                }
            } else {
                {
                    auto response = partition.RecvZeroBlocksResponse();
                    UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
                }
            }

            {
                auto response = partition.RecvDrainResponse();
                UNIT_ASSERT_VALUES_EQUAL_C(
                    S_OK,
                    response->GetStatus(),
                    TStringBuilder() << testName << ": check drain response"
                );
            }

            intercept = true;
        };

        partition.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(0));
        test("write fresh", true);

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1024));
        test("write blob", true);

        partition.SendZeroBlocksRequest(TBlockRange32::MakeOneBlock(0));
        test("zero fresh", false);

        partition.SendZeroBlocksRequest(TBlockRange32::WithLength(0, 1024));
        test("zero blob", false);
    }

    Y_UNIT_TEST(ShouldProperlyHandleCollectGarbageErrors)
    {
        const auto channelCount = 6;
        const auto groupCount = channelCount - DataChannelOffset;

        TTestEnv env(0, 1, channelCount, groupCount);
        auto& runtime = env.GetRuntime();
        auto tabletId = InitTestActorRuntime(env, runtime, channelCount, channelCount);

        TPartitionClient partition(runtime, 0, tabletId);
        partition.WaitReady();

        bool channel3requestObserved = false;
        bool channel4requestObserved = false;
        bool channel4responseObserved = false;
        bool deleteGarbageObserved = false;
        bool sendError = true;

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCollectGarbage: {
                        auto* msg = event->Get<TEvBlobStorage::TEvCollectGarbage>();
                        if (3 == msg->Channel) {
                            channel3requestObserved = true;
                            if (sendError) {
                                auto response =
                                    std::make_unique<TEvBlobStorage::TEvCollectGarbageResult>(
                                        NKikimrProto::ERROR,
                                        0,  // doesn't matter
                                        0,  // doesn't matter
                                        0,  // doesn't matter
                                        msg->Channel
                                    );

                                runtime.Send(new IEventHandle(
                                    event->Sender,
                                    event->Recipient,
                                    response.release(),
                                    0, // flags
                                    0
                                ), 0);

                                return TTestActorRuntime::EEventAction::DROP;
                            }
                        } else if (4 == msg->Channel) {
                            channel4requestObserved = true;
                        }

                        break;
                    }

                    case TEvBlobStorage::EvCollectGarbageResult: {
                        auto* msg = event->Get<TEvBlobStorage::TEvCollectGarbageResult>();
                        if (4 == msg->Channel) {
                            channel4responseObserved = true;
                        }

                        break;
                    }

                    case TEvPartitionPrivate::EvDeleteGarbageRequest: {
                        deleteGarbageObserved = true;

                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // 10 blobs needed to trigger automatic collect
        for (ui32 i = 0; i < 9; ++i) {
            partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        }
        partition.Compaction();
        partition.Cleanup();
        partition.SendCollectGarbageRequest();
        {
            auto response = partition.RecvCollectGarbageResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                MAKE_KIKIMR_ERROR(NKikimrProto::ERROR),
                response->GetStatus()
            );
        }
        UNIT_ASSERT(channel3requestObserved);
        UNIT_ASSERT(channel4requestObserved);
        UNIT_ASSERT(channel4responseObserved);
        UNIT_ASSERT(!deleteGarbageObserved);
        channel3requestObserved = false;
        channel4requestObserved = false;
        channel4responseObserved = false;
        sendError = false;

        runtime.AdvanceCurrentTime(TDuration::Seconds(10));
        runtime.DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(10));

        UNIT_ASSERT(channel3requestObserved);
        UNIT_ASSERT(channel4requestObserved);
        UNIT_ASSERT(channel4responseObserved);
        UNIT_ASSERT(deleteGarbageObserved);
    }

    void DoTestCollectGarbageCriticalEvent(
        ui32 errorCode,
        TString errorMessage,
        ui64 expectedCriticalEventCount)
    {
        const auto channelCount = 6;
        const auto groupCount = channelCount - DataChannelOffset;

        auto config = DefaultConfig();
        config.SetDontEnqueueCollectGarbageUponPartitionStartup(true);

        TTestEnv env(0, 1, channelCount, groupCount);
        auto& runtime = env.GetRuntime();
        const auto tabletId =
            InitTestActorRuntime(env, runtime, channelCount, channelCount, config);

        TPartitionClient partition(runtime, 0, tabletId);
        partition.WaitReady();

        // Explicitly complete the initial whole-history GC.
        // After this, the usual CollectGarbageThreshold logic becomes active.
        partition.CollectGarbage();

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);

        const auto collectGarbageError = counters->GetCounter(
            "AppCriticalEvents/CollectGarbageError",
            true);

        UNIT_ASSERT_VALUES_EQUAL(0, collectGarbageError->Val());

        bool errorSent = false;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvDeleteGarbageRequest &&
                    !errorSent)
                {
                    errorSent = true;

                    auto response = std::make_unique<
                        TEvPartitionPrivate::TEvDeleteGarbageResponse>(
                        MakeError(errorCode, errorMessage));

                    runtime.Send(
                        new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0,  // flags
                            event->Cookie),
                        0);

                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // One pending blob is below default automatic GC threshold.
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);

        partition.SendCollectGarbageRequest();
        const auto response = partition.RecvCollectGarbageResponse();

        UNIT_ASSERT_C(errorSent, "EvDeleteGarbageRequest was not intercepted");

        // The error must still be returned to the caller.
        UNIT_ASSERT_VALUES_EQUAL(errorCode, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(errorMessage, response->GetErrorReason());

        // Check that the error produces the expected number of critical events.
        UNIT_ASSERT_VALUES_EQUAL(expectedCriticalEventCount, collectGarbageError->Val());
    }

    Y_UNIT_TEST(ShouldReportCriticalEventForNonRetriableCollectGarbageError)
    {
        DoTestCollectGarbageCriticalEvent(
            E_FAIL,
            "non-retriable collect garbage error",
            1);
    }

    Y_UNIT_TEST(ShouldNotReportCriticalEventForRetriableCollectGarbageError)
    {
        DoTestCollectGarbageCriticalEvent(
            E_REJECTED,
            "tablet is shutting down",
            0);
    }

    Y_UNIT_TEST(ShouldNotReportCriticalEventForRetriableHardCollectGarbageError)
    {
        auto config = DefaultConfig();
        config.SetDontEnqueueCollectGarbageUponPartitionStartup(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // Finish any startup work before installing the observer. This is
        // particularly relevant for partition v1, where startup GC is enabled.
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);

        const auto collectGarbageError = counters->GetCounter(
            "AppCriticalEvents/CollectGarbageError",
            true);

        UNIT_ASSERT_VALUES_EQUAL(0, collectGarbageError->Val());

        bool retriableErrorSent = false;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvBlobStorage::EvCollectGarbage &&
                    !retriableErrorSent)
                {
                    const auto* request =
                        event->Get<TEvBlobStorage::TEvCollectGarbage>();

                    if (request->Hard &&
                        request->Channel == DataChannelOffset)
                    {
                        retriableErrorSent = true;

                        // NKikimrProto::NOTREADY is classified by GetErrorKind()
                        // as EErrorKind::ErrorRetriable.
                        auto response = std::make_unique<
                            TEvBlobStorage::TEvCollectGarbageResult>(
                            NKikimrProto::NOTREADY,
                            0,   // tablet id doesn't matter
                            0,   // record generation doesn't matter
                            0,   // per-generation counter doesn't matter
                            request->Channel);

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

        const auto httpResponse = partition.RemoteHttpInfo(
            BuildRemoteHttpQuery(
                TestTabletId,
                {
                    {"action", "collectGarbage"},
                    {"type", "hard"},
                }),
            HTTP_METHOD::HTTP_METHOD_POST);

        // Check that the simulated error reached the caller.
        UNIT_ASSERT(retriableErrorSent);
        UNIT_ASSERT_C(
            httpResponse->Html.Contains("NOTREADY"),
            httpResponse->Html);

        // Hard GC must not report a retriable failure as critical either.
        UNIT_ASSERT_VALUES_EQUAL(0, collectGarbageError->Val());
    }

    Y_UNIT_TEST(ShouldExecuteCollectGarbageAtStartup)
    {
        const auto channelCount = 7;
        const auto groupCount = channelCount - DataChannelOffset;

        auto isDataChannel = [&] (ui64 ch) {
            return (ch >= DataChannelOffset) && (ch < channelCount);
        };

        NProto::TStorageServiceConfig config = DefaultConfig();

        TTestEnv env(0, 1, channelCount, groupCount);
        auto& runtime = env.GetRuntime();
        const auto tabletId = InitTestActorRuntime(env, runtime, channelCount, channelCount, config);

        TPartitionClient partition(runtime, 0, tabletId);

        ui32 gcRequests = 0;
        bool deleteGarbageSeen = false;

        NActors::TActorId gcActor = {};

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCollectGarbage: {
                        auto* msg = event->Get<TEvBlobStorage::TEvCollectGarbage>();
                        if (msg->TabletId == tabletId &&
                            isDataChannel(msg->Channel))
                        {
                            if (!gcActor || gcActor == event->Sender) {
                                gcActor = event->Sender;
                                ++gcRequests;
                            }
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvDeleteGarbageRequest: {
                        deleteGarbageSeen = true;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvPartitionPrivate::EvCollectGarbageResponse);
            runtime.DispatchEvents(options);
        }

        UNIT_ASSERT_VALUES_EQUAL(3, gcRequests);
        UNIT_ASSERT_VALUES_EQUAL(false, deleteGarbageSeen);
    }

    Y_UNIT_TEST(ShouldCorrectlyHandleTabletInfoChannelCountMoreThanConfigChannelCount)
    {
        constexpr ui32 channelCount = 7;
        constexpr ui32 tabletInfoChannelCount = 11;

        TTestEnv env(0, 1, tabletInfoChannelCount, 4);
        auto& runtime = env.GetRuntime();

        const auto tabletId = InitTestActorRuntime(
            env,
            runtime,
            channelCount,
            tabletInfoChannelCount);

        TPartitionClient partition(runtime, 0, tabletId);
        partition.WaitReady();

        for (ui32 i = 0; i < 30; ++i) {
            partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        }

        partition.Compaction();
        partition.CollectGarbage();
    }

    Y_UNIT_TEST(ShouldCorrectlyHandleTabletInfoChannelCountLessThanConfigChannelCount)
    {
        constexpr ui32 channelCount = 11;
        constexpr ui32 tabletInfoChannelCount = 7;

        TTestEnv env(0, 1, tabletInfoChannelCount, 4);
        auto& runtime = env.GetRuntime();

        const auto tabletId = InitTestActorRuntime(
            env,
            runtime,
            channelCount,
            tabletInfoChannelCount);

        TPartitionClient partition(runtime, 0, tabletId);
        partition.WaitReady();

        for (ui32 i = 0; i < 30; ++i) {
            partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        }

        partition.Compaction();
        partition.CollectGarbage();
    }

    Y_UNIT_TEST(ShouldFillEnryptedBlockMaskWhenReadBlock)
    {
        auto range = TBlockRange32::WithLength(0, 16);
        auto emptyBlock = TString::Uninitialized(DefaultBlockSize);

        auto bitmap = CreateBitmap(16);

        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            partition.Flush();

            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

            TVector<TString> blocks;
            auto sglist = ResizeBlocks(blocks, range.Size(), emptyBlock);
            auto localResponse = partition.ReadBlocksLocal(range, sglist);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(localResponse));
        }

        {
            auto writeRange = TBlockRange32::WithLength(1, 4);
            partition.WriteBlocks(writeRange, char(4));
            MarkWrittenBlocks(bitmap, writeRange);

            auto zeroRange = TBlockRange32::WithLength(5, 3);
            partition.ZeroBlocks(zeroRange);
            MarkZeroedBlocks(bitmap, zeroRange);

            auto writeRangeLocal = TBlockRange32::WithLength(8, 3);
            partition.WriteBlocksLocal(writeRangeLocal, GetBlockContent(4));
            MarkWrittenBlocks(bitmap, writeRangeLocal);

            auto zeroRangeLocal = TBlockRange32::WithLength(12, 3);
            partition.ZeroBlocks(zeroRangeLocal);
            MarkZeroedBlocks(bitmap, zeroRangeLocal);

            partition.Flush();

            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

            TVector<TString> blocks;
            auto sglist = ResizeBlocks(blocks, range.Size(), emptyBlock);
            auto localResponse = partition.ReadBlocksLocal(range, sglist);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(localResponse));
        }

        {
            auto zeroRange = TBlockRange32::WithLength(1, 3);
            partition.ZeroBlocks(zeroRange);
            MarkZeroedBlocks(bitmap, zeroRange);

            auto writeRange = TBlockRange32::WithLength(5, 3);
            partition.WriteBlocks(writeRange, char(4));
            MarkWrittenBlocks(bitmap, writeRange);

            auto zeroRangeLocal = TBlockRange32::WithLength(8, 3);
            partition.ZeroBlocks(zeroRangeLocal);
            MarkZeroedBlocks(bitmap, zeroRangeLocal);

            auto writeRangeLocal = TBlockRange32::WithLength(12, 3);
            partition.WriteBlocksLocal(writeRangeLocal, GetBlockContent(4));
            MarkWrittenBlocks(bitmap, writeRangeLocal);

            partition.Flush();

            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

            TVector<TString> blocks;
            auto sglist = ResizeBlocks(blocks, range.Size(), emptyBlock);
            auto localResponse = partition.ReadBlocksLocal(range, sglist);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(localResponse));
        }
    }

    Y_UNIT_TEST(ShouldFillEnryptedBlockMaskWhenReadBlockFromOverlayDisk)
    {
        TPartitionContent baseContent = {
        /*|    0     |    1    |    2     |    3 ... 5    |    6     |    7    |    8    |    9     |    10...12    |    13    |   14    |    15    |*/
            TFresh(1), TEmpty(), TFresh(2), TBlob(2, 3, 3), TFresh(4), TEmpty(), TEmpty(), TFresh(5), TBlob(3, 6, 3), TFresh(7), TEmpty(), TFresh(8)
        };

        auto range = TBlockRange32::WithLength(0, 16);
        auto emptyBlock = TString::Uninitialized(DefaultBlockSize);

        auto bitmap = CreateBitmap(16);

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        {
            partition.Flush();

            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

            TVector<TString> blocks;
            auto sglist = ResizeBlocks(blocks, range.Size(), emptyBlock);
            auto localResponse = partition.ReadBlocksLocal(range, sglist);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(localResponse));
        }

        {
            auto writeRange = TBlockRange32::WithLength(1, 4);
            partition.WriteBlocks(writeRange, char(4));
            MarkWrittenBlocks(bitmap, writeRange);

            auto zeroRange = TBlockRange32::WithLength(5, 3);
            partition.ZeroBlocks(zeroRange);
            MarkZeroedBlocks(bitmap, zeroRange);

            auto writeRangeLocal = TBlockRange32::WithLength(8, 3);
            partition.WriteBlocksLocal(writeRangeLocal, GetBlockContent(4));
            MarkWrittenBlocks(bitmap, writeRangeLocal);

            auto zeroRangeLocal = TBlockRange32::WithLength(12, 3);
            partition.ZeroBlocks(zeroRangeLocal);
            MarkZeroedBlocks(bitmap, zeroRangeLocal);

            partition.Flush();

            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

            TVector<TString> blocks;
            auto sglist = ResizeBlocks(blocks, range.Size(), emptyBlock);
            auto localResponse = partition.ReadBlocksLocal(range, sglist);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(localResponse));
        }

        {
            auto zeroRange = TBlockRange32::WithLength(1, 3);
            partition.ZeroBlocks(zeroRange);
            MarkZeroedBlocks(bitmap, zeroRange);

            auto writeRange = TBlockRange32::WithLength(5, 3);
            partition.WriteBlocks(writeRange, char(4));
            MarkWrittenBlocks(bitmap, writeRange);

            auto zeroRangeLocal = TBlockRange32::WithLength(8, 3);
            partition.ZeroBlocks(zeroRangeLocal);
            MarkZeroedBlocks(bitmap, zeroRangeLocal);

            auto writeRangeLocal = TBlockRange32::WithLength(12, 3);
            partition.WriteBlocksLocal(writeRangeLocal, GetBlockContent(4));
            MarkWrittenBlocks(bitmap, writeRangeLocal);

            partition.Flush();

            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(response));

            TVector<TString> blocks;
            auto sglist = ResizeBlocks(blocks, range.Size(), emptyBlock);
            auto localResponse = partition.ReadBlocksLocal(range, sglist);
            UNIT_ASSERT(bitmap == GetUnencryptedBlockMask(localResponse));
        }
    }

    Y_UNIT_TEST(ShouldNotKillTabletBeforeMaxReadBlobErrorsHappen)
    {
        const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();

        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        config.SetMaxReadBlobErrorsBeforeSuicide(5);

        auto r = PrepareTestActorRuntime(config);
        auto& runtime = *r;

        TPartitionClient partition(runtime);
        partition.WaitReady();
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1001), 1);

        NKikimrProto::TLogoBlobID blobId;
        {
            auto response = partition.DescribeBlocks(
                TBlockRange32::WithLength(0, 1001),
                "");
            UNIT_ASSERT_VALUES_EQUAL(1, response->Record.BlobPiecesSize());
            blobId = response->Record.GetBlobPieces(0).GetBlobId();
        }

        ui32 readBlobCount = 0;
        bool readBlobShouldFail = true;
        bool readBlobShouldViolateContract = true;

        const auto eventHandler = [&] (const TEvBlobStorage::TEvGet::TPtr& ev) {
            auto& msg = *ev->Get();

            for (ui32 i = 0; i < msg.QuerySize; i++) {
                NKikimr::TLogoBlobID expected = LogoBlobIDFromLogoBlobID(blobId);
                NKikimr::TLogoBlobID actual = msg.Queries[i].Id;

                if (expected.IsSameBlob(actual)) {
                    readBlobCount++;

                    if (readBlobShouldViolateContract) {
                        auto response =
                            std::make_unique<TEvBlobStorage::TEvGetResult>(
                                NKikimrProto::OK,
                                msg.QuerySize,
                                0);
                        for (ui32 j = 0; j < msg.QuerySize; ++j) {
                            response->Responses[j].Status = NKikimrProto::OK;
                            // Leave the blob id invalid to violate the
                            // contract.
                        }
                        runtime.Schedule(
                            new IEventHandle(
                                ev->Sender,
                                ev->Recipient,
                                response.release(),
                                0,
                                ev->Cookie),
                            TDuration());
                        return true;
                    }

                    if (readBlobShouldFail) {
                        auto response = std::make_unique<TEvBlobStorage::TEvGetResult>(
                            NKikimrProto::ERROR,
                            msg.QuerySize,
                            0);  // groupId

                        runtime.Schedule(
                            new IEventHandle(
                                ev->Sender,
                                ev->Recipient,
                                response.release(),
                                0,
                                ev->Cookie),
                            TDuration());
                        return true;
                    }
                }
            }

            return false;
        };

        runtime.SetEventFilter(
            [eventHandler] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                bool handled = false;

                const auto wrapped = [&] (const auto& ev) {
                    handled = eventHandler(ev);
                };

                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvBlobStorage::TEvGet, wrapped);
                }
                return handled;
            }
        );

        bool suicideHappened = false;

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvTablet::EEv::EvTabletDead: {
                        suicideHappened = true;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(ev);
            }
        );

        for (ui32 i = 0; i <= config.GetMaxReadBlobErrorsBeforeSuicide(); ++i) {
            partition.SendReadBlocksRequest(0);
            auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
            UNIT_ASSERT_VALUES_EQUAL(i + 1, readBlobCount);
            UNIT_ASSERT(!suicideHappened);
        }

        readBlobShouldViolateContract = false;
        for (ui32 i = 0; i < config.GetMaxReadBlobErrorsBeforeSuicide(); ++i) {
            auto request = partition.CreateReadBlocksRequest(0);
            request->Record.MutableHeaders()->SetIsBackgroundRequest(true);
            partition.SendToPipe(std::move(request));
            UNIT_ASSERT(
                FAILED(partition.RecvReadBlocksResponse()->GetStatus()));
            UNIT_ASSERT(!suicideHappened);
        }

        readBlobCount = 0;

        for (ui32 i = 1; i < config.GetMaxReadBlobErrorsBeforeSuicide(); i++) {
            partition.SendReadBlocksRequest(0);
            auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));

            UNIT_ASSERT_VALUES_EQUAL(i, readBlobCount);
            UNIT_ASSERT(!suicideHappened);
        }

        partition.SendReadBlocksRequest(0);
        auto response = partition.RecvReadBlocksResponse();
        UNIT_ASSERT(FAILED(response->GetStatus()));

        UNIT_ASSERT_VALUES_EQUAL(
            config.GetMaxReadBlobErrorsBeforeSuicide(),
            readBlobCount);
        UNIT_ASSERT(suicideHappened);
        suicideHappened = false;

        {
            TPartitionClient partition(runtime);
            partition.WaitReady();

            readBlobShouldFail = false;
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(1),
                GetBlockContent(partition.ReadBlocks(0))
            );
            UNIT_ASSERT(!suicideHappened);
        }
    }

    Y_UNIT_TEST(ShouldNotKillTabletBeforeMaxWriteBlobErrorsHappen)
    {
        const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();

        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        config.SetMaxWriteBlobErrorsBeforeSuicide(5);
        config.SetMaxIORequestsInFlight(1);

        auto runtime = PrepareTestActorRuntime(config, 2048);

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        auto contractViolationErrors = counters->GetCounter(
            GetCriticalEventForContractViolationWriteBlobError(),
            true);

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1001), 1);

        UNIT_ASSERT_VALUES_EQUAL(0, contractViolationErrors->Val());
        ui64 expectedContractViolationErrors = 0;
        bool cancelWriteBlob = true;
        bool writeBlobShouldViolateContract = true;
        ui32 putRequests = 0;
        const auto eventHandler = [&](const TEvBlobStorage::TEvPut::TPtr& ev)
        {
            ++putRequests;
            TLogoBlobID logoBlobId;
            auto response = std::make_unique<TEvBlobStorage::TEvPutResult>(
                writeBlobShouldViolateContract ? NKikimrProto::OK
                                               : NKikimrProto::ERROR,
                logoBlobId,
                0,   // statusFlags
                0,   // groupId
                0    // approximateFreeSpaceShare
            );

            runtime->Schedule(
                new IEventHandle(
                    ev->Sender,
                    ev->Recipient,
                    response.release(),
                    0,
                    ev->Cookie),
                TDuration());

            return true;
        };

        runtime->SetEventFilter(
            [eventHandler] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                bool handled = false;

                const auto wrapped = [&] (const auto& ev) {
                    handled = eventHandler(ev);
                };

                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvBlobStorage::TEvPut, wrapped);
                }
                return handled;
            }
        );

        bool suicideHappened = false;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobRequest: {
                        if (cancelWriteBlob) {
                            TGuardedSgList sglist;
                            sglist.Close();
                            ev->Get<TEvPartitionCommonPrivate::
                                        TEvWriteBlobRequest>()
                                ->Data = std::move(sglist);
                        }
                        break;
                    }
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                        const auto* msg = ev->Get<
                            TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                        UNIT_ASSERT(
                            msg->ErrorSource ==
                            (cancelWriteBlob
                                 ? EErrorSource::Regular
                                 : (writeBlobShouldViolateContract
                                        ? EErrorSource::ContractViolation
                                        : EErrorSource::BlobStorage)));
                        break;
                    }
                    case TEvPartitionCommonPrivate::EvWriteBlobCompleted: {
                        const auto* msg = ev->Get<
                            TEvPartitionCommonPrivate::TEvWriteBlobCompleted>();
                        UNIT_ASSERT(
                            msg->ErrorSource ==
                            (cancelWriteBlob
                                 ? EErrorSource::Regular
                                 : (writeBlobShouldViolateContract
                                        ? EErrorSource::ContractViolation
                                        : EErrorSource::BlobStorage)));
                        expectedContractViolationErrors +=
                            msg->ErrorSource == EErrorSource::ContractViolation;
                        UNIT_ASSERT_VALUES_EQUAL(
                            expectedContractViolationErrors,
                            contractViolationErrors->Val());
                        break;
                    }
                    case TEvTablet::EEv::EvTabletDead: {
                        suicideHappened = true;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(ev);
            }
        );

        for (ui32 i = 0; i <= config.GetMaxWriteBlobErrorsBeforeSuicide(); ++i)
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1001),
                1);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_CANCELLED, response->GetStatus());
            UNIT_ASSERT(!suicideHappened);
            UNIT_ASSERT_VALUES_EQUAL(0, putRequests);
        }

        cancelWriteBlob = false;

        for (ui32 i = 0; i <= config.GetMaxWriteBlobErrorsBeforeSuicide(); ++i)
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 1001),
                1);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
            UNIT_ASSERT(!suicideHappened);
            UNIT_ASSERT_VALUES_EQUAL(i + 1, putRequests);
        }

        writeBlobShouldViolateContract = false;

        for (ui32 i = 1; i < config.GetMaxWriteBlobErrorsBeforeSuicide(); i++) {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1001), 1);
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
            UNIT_ASSERT(!suicideHappened);
        }

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 1001), 1);
        auto response = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT(FAILED(response->GetStatus()));

        UNIT_ASSERT(suicideHappened);
    }

    Y_UNIT_TEST(ShouldIgnoreOutOfSpaceAndRestartOnBlockedWriteBlob)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        config.SetMaxWriteBlobErrorsBeforeSuicide(3);
        config.SetMaxIORequestsInFlight(1);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto status = NKikimrProto::OUT_OF_SPACE;
        bool tabletDead = false;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult &&
                    !tabletDead)
                {
                    ev->Get<TEvBlobStorage::TEvPutResult>()->Status = status;
                    if (status == NKikimrProto::BLOCKED) {
                        return StorageStateChanger(
                            NKikimrBlobStorage::StatusDiskSpaceRed)(ev);
                    }
                } else if (ev->GetTypeRewrite() == TEvTablet::EvTabletDead) {
                    tabletDead = true;
                }
                return TTestActorRuntime::DefaultObserverFunc(ev);
            });

        const auto range = TBlockRange32::WithLength(0, 512);
        for (ui32 i = 0; i < config.GetMaxWriteBlobErrorsBeforeSuicide(); ++i) {
            partition.SendWriteBlocksRequest(range, 1);
            UNIT_ASSERT(
                FAILED(partition.RecvWriteBlocksResponse()->GetStatus()));
            UNIT_ASSERT(!tabletDead);
        }

        status = NKikimrProto::BLOCKED;
        partition.SendWriteBlocksRequest(range, 1);
        UNIT_ASSERT(FAILED(partition.RecvWriteBlocksResponse()->GetStatus()));
        UNIT_ASSERT(tabletDead);
    }

    Y_UNIT_TEST(ShouldNotRestartOnWriteBlobErrorWithFullDiskFlags)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        config.SetMaxWriteBlobErrorsBeforeSuicide(1);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& ev)
            {
                UNIT_ASSERT(ev->GetTypeRewrite() != TEvTablet::EvTabletDead);
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult) {
                    ev->Get<TEvBlobStorage::TEvPutResult>()->Status =
                        NKikimrProto::ERROR;
                    return StorageStateChanger(
                        NKikimrBlobStorage::StatusDiskSpaceRed)(ev);
                }
                return TTestActorRuntime::DefaultObserverFunc(ev);
            });

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 512), 1);
        UNIT_ASSERT(FAILED(partition.RecvWriteBlocksResponse()->GetStatus()));
        partition.SendCompactionRequest();
        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_OUT_OF_SPACE,
            partition.RecvCompactionResponse()->GetStatus());
    }

    Y_UNIT_TEST(ShouldRejectSmallWritesAfterReachingFreshByteCountHardLimit)
    {
        NProto::TStorageServiceConfig config;
        config.SetFreshByteCountHardLimitHDD(8_KB);
        config.SetFlushThresholdHDD(4_MB);
        config.SetFreshChannelWriteRequestsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);
        partition.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);

        partition.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(0), 1);
        auto response = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(
            HasProtoFlag(response->GetError().GetFlags(), NProto::EF_SILENT));

        partition.Flush();

        partition.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(0), 1);
        response = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(
        ShouldRejectSmallWritesAndZerosAfterReachingFreshLogicalBlocksByteCountHardLimit)
    {
        NProto::TStorageServiceConfig config;
        config.SetFreshLogicalBlocksByteCountHardLimit(8_KB);
        config.SetFlushThresholdHDD(4_MB);
        config.SetFreshChannelWriteRequestsEnabled(true);
        config.SetFreshChannelZeroRequestsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.ZeroBlocks(TBlockRange32::MakeOneBlock(0));
        partition.ZeroBlocks(TBlockRange32::MakeOneBlock(1));

        partition.SendZeroBlocksRequest(TBlockRange32::MakeOneBlock(2));
        auto zeroResponse = partition.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            zeroResponse->GetStatus(),
            zeroResponse->GetErrorReason());
        UNIT_ASSERT(HasProtoFlag(
            zeroResponse->GetError().GetFlags(),
            NProto::EF_SILENT));
        UNIT_ASSERT_STRING_CONTAINS(
            zeroResponse->GetErrorReason(),
            "FreshLogicalBlocksByteCountHardLimit");

        partition.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(2), 1);
        auto writeResponse = partition.RecvWriteBlocksResponse();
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

        partition.Flush();

        partition.SendZeroBlocksRequest(2);
        zeroResponse = partition.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            zeroResponse->GetStatus(),
            zeroResponse->GetErrorReason());

        partition.SendWriteBlocksRequest(TBlockRange32::MakeOneBlock(3), 1);
        writeResponse = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            writeResponse->GetStatus(),
            writeResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldCorrectlyScanDiskWithoutBrokenBlobs)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(0, 1024 * 10),
            1);
        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1024 * 5, 1024 * 11),
            1);

        const auto step = 16;
        for (ui32 i = 1024 * 10; i < 1024 * 12; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step), 1);
        }

        for (ui32 i = 1024 * 20; i < 1024 * 21; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step + 1), 1);
        }

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1001111, 1001210),
            1);

        partition.ZeroBlocks(TBlockRange32::MakeClosedInterval(1024, 3023));
        partition.ZeroBlocks(TBlockRange32::MakeClosedInterval(5024, 5033));


        const ui64 mixedBlobsCount = 4;
        const ui64 mergedBlobsCount = 20;
        const ui64 blobsCount = mixedBlobsCount + mergedBlobsCount;
        const ui64 scannableBlobsCount = 22;

        {
            const auto stats = partition.StatPartition()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                mixedBlobsCount,
                stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                mergedBlobsCount,
                stats.GetMergedBlobsCount());
        }

        ui32 completionStatus = -1;
        ui32 readBlobCount = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvScanDiskCompleted: {
                        using TEv =
                            TEvPartitionPrivate::TEvScanDiskCompleted;
                        const auto* msg = event->Get<TEv>();
                        completionStatus = msg->GetStatus();
                        break;
                    }
                    case TEvPartitionCommonPrivate::EvReadBlobResponse: {
                        using TEv =
                            TEvPartitionCommonPrivate::TEvReadBlobResponse;
                        const auto* msg = event->Get<TEv>();
                        UNIT_ASSERT(!FAILED(msg->GetStatus()));
                        ++readBlobCount;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const auto checkScanDisk = [&] (ui32 blobsPerBatch) {
            completionStatus = -1;
            readBlobCount = 0;

            const auto response = partition.ScanDisk(blobsPerBatch);

            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionPrivate::EvScanDiskCompleted);
            runtime->DispatchEvents(options, TDuration::Seconds(1));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, completionStatus);
            UNIT_ASSERT_VALUES_EQUAL(
                scannableBlobsCount,
                readBlobCount);

            const auto progress = partition.GetScanDiskStatus();
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                progress->Record.GetProgress().GetIsCompleted());
            UNIT_ASSERT_VALUES_EQUAL(
                blobsCount,
                progress->Record.GetProgress().GetTotal());
            UNIT_ASSERT_VALUES_EQUAL(
                blobsCount,
                progress->Record.GetProgress().GetProcessed());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                progress->Record.GetProgress().GetBrokenBlobs().size());
        };

        checkScanDisk(100);
        checkScanDisk(2);
        checkScanDisk(1);
        checkScanDisk(10);
    }

    Y_UNIT_TEST(ShouldCorrectlyScanDiskWithBrokenBlobs)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(0, 1024 * 10), 1);
        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(1024 * 5, 1024 * 11), 1);

        const auto step = 16;
        for (ui32 i = 1024 * 10; i < 1024 * 12; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step), 1);
        }

        for (ui32 i = 1024 * 20; i < 1024 * 21; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step + 1), 1);
        }

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1001111, 1001210),
            1);

        const ui64 mixedBlobsCount = 4;
        const ui64 mergedBlobsCount = 18;
        const ui64 blobsCount = mixedBlobsCount + mergedBlobsCount;

        {
            const auto stats = partition.StatPartition()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                mixedBlobsCount,
                stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                mergedBlobsCount,
                stats.GetMergedBlobsCount());
        }

        ui32 completionStatus = -1;

        TVector<bool> brokenBlobsIndexes;
        ui32 index = 0;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvScanDiskCompleted: {
                        using TEv =
                            TEvPartitionPrivate::TEvScanDiskCompleted;
                        const auto* msg = event->Get<TEv>();

                        completionStatus = msg->GetStatus();
                        break;
                    }
                    case TEvPartitionCommonPrivate::EvReadBlobResponse: {
                        using TEv =
                            TEvPartitionCommonPrivate::TEvReadBlobResponse;

                        UNIT_ASSERT(index < brokenBlobsIndexes.size());

                        if (brokenBlobsIndexes[index++]) {
                            auto response = std::make_unique<TEv>(
                                MakeError(
                                    E_REJECTED,
                                    "blob is broken"));

                            runtime->Send(new IEventHandle(
                                event->Recipient,
                                event->Sender,
                                response.release(),
                                0, // flags
                                event->Cookie
                            ), 0);

                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const auto checkScanDisk = [&] (ui32 blobsPerBatch) {
            completionStatus = -1;
            index = 0;

            const auto response = partition.ScanDisk(blobsPerBatch);

            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionPrivate::EvScanDiskCompleted);
            runtime->DispatchEvents(options, TDuration::Seconds(1));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, completionStatus);

            const auto progress = partition.GetScanDiskStatus();

            UNIT_ASSERT_VALUES_EQUAL(
                true,
                progress->Record.GetProgress().GetIsCompleted());
            UNIT_ASSERT_VALUES_EQUAL(
                blobsCount,
                progress->Record.GetProgress().GetTotal());
            UNIT_ASSERT_VALUES_EQUAL(
                blobsCount,
                progress->Record.GetProgress().GetProcessed());

            int brokenBlobsCountExpected = 0;
            for (bool isBroken : brokenBlobsIndexes) {
                if (isBroken) {
                    ++brokenBlobsCountExpected;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(
                brokenBlobsCountExpected,
                progress->Record.GetProgress().GetBrokenBlobs().size());
        };

        brokenBlobsIndexes = TVector<bool>(blobsCount);
        brokenBlobsIndexes[0] = true;
        brokenBlobsIndexes[1] = true;
        brokenBlobsIndexes[4] = true;

        checkScanDisk(100);
        checkScanDisk(2);

        brokenBlobsIndexes = TVector<bool>(blobsCount, true);

        checkScanDisk(1);
        checkScanDisk(10);
    }

    Y_UNIT_TEST(ShouldCorrectlyUpdatePartialScanDiskProgress)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(0, 1024 * 10),
            1);
        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1024 * 5, 1024 * 11),
            1);

        const auto step = 16;
        for (ui32 i = 1024 * 10; i < 1024 * 12; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step), 1);
        }

        for (ui32 i = 1024 * 20; i < 1024 * 21; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step + 1), 1);
        }

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1001111, 1001210),
            1);

        ui32 batchCount = 0;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvScanDiskBatchResponse: {
                        if (++batchCount == 2) {
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const ui32 blobsPerBatch = 3;
        const auto response = partition.ScanDisk(blobsPerBatch);

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        const auto progress = partition.GetScanDiskStatus();

        UNIT_ASSERT_VALUES_EQUAL(
            false,
            progress->Record.GetProgress().GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(
            blobsPerBatch,
            progress->Record.GetProgress().GetProcessed());
        UNIT_ASSERT_LT(
            blobsPerBatch,
            progress->Record.GetProgress().GetTotal());
    }

    Y_UNIT_TEST(ShouldFailGetScanDiskStatusIfNoOperationRunning)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(0, 1024 * 10), 1);

        partition.SendGetScanDiskStatusRequest();
        const auto progress = partition.RecvGetScanDiskStatusResponse();
        UNIT_ASSERT(FAILED(progress->GetStatus()));
    }

    Y_UNIT_TEST(ShouldSuccessfullyScanDiskIfDiskIsEmpty)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const ui32 blobsPerBatch = 10;
        const auto response = partition.ScanDisk(blobsPerBatch);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvPartitionPrivate::EvScanDiskCompleted);
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        const auto progress = partition.GetScanDiskStatus();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            progress->Record.GetProgress().GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            progress->Record.GetProgress().GetTotal());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            progress->Record.GetProgress().GetProcessed());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            progress->Record.GetProgress().GetBrokenBlobs().size());
    }

    Y_UNIT_TEST(ShouldBlockCleanupDuringScanDisk)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);

        ui32 cnt = 0;
        TAutoPtr<IEventHandle> savedEvent;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) mutable {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvScanDiskBatchRequest: {
                        if (++cnt == 1) {
                            savedEvent = event.Release();
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        partition.ScanDisk(10);
        partition.Compaction();

        {
            const auto stats = partition.StatPartition()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(5, stats.GetMergedBlobsCount());
        }

        {
            partition.SendCleanupRequest();
            const auto response = partition.RecvCleanupResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
        }

        runtime->Send(savedEvent.Release());

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvPartitionPrivate::EvScanDiskCompleted);
        runtime->DispatchEvents(options);

        partition.Cleanup();

        {
            const auto stats = partition.StatPartition()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }

        const auto progress = partition.GetScanDiskStatus();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            progress->Record.GetProgress().GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(
            progress->Record.GetProgress().GetTotal(),
            progress->Record.GetProgress().GetProcessed());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            progress->Record.GetProgress().GetBrokenBlobs().size());
    }

    Y_UNIT_TEST(ShouldFailScanDiskIfAlreadyRunning)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);

        ui32 cnt = 0;
        TAutoPtr<IEventHandle> savedEvent;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) mutable {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvScanDiskBatchRequest: {
                        if (++cnt == 1) {
                            savedEvent = event.Release();
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const auto responseFirst = partition.ScanDisk(10);
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            responseFirst->Record.GetError().GetCode());

        const auto responseDuplicate = partition.ScanDisk(10);
        UNIT_ASSERT_VALUES_EQUAL(
            S_ALREADY,
            responseDuplicate->Record.GetError().GetCode());

        runtime->Send(savedEvent.Release());

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvPartitionPrivate::EvScanDiskCompleted);
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        const auto progress = partition.GetScanDiskStatus();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            progress->Record.GetProgress().GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(
            progress->Record.GetProgress().GetTotal(),
            progress->Record.GetProgress().GetProcessed());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            progress->Record.GetProgress().GetBrokenBlobs().size());
    }

    Y_UNIT_TEST(ShouldCorrectlyScanDiskAfterPartitionReboot)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(0, 1024 * 10),
            1);
        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1024 * 5, 1024 * 11),
            1);

        const auto step = 16;
        for (ui32 i = 1024 * 10; i < 1024 * 12; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step), 1);
        }

        for (ui32 i = 1024 * 20; i < 1024 * 21; i += step) {
            partition.WriteBlocks(TBlockRange32::WithLength(i, step + 1), 1);
        }

        partition.WriteBlocks(
            TBlockRange32::MakeClosedInterval(1001111, 1001210),
            1);

        partition.ZeroBlocks(TBlockRange32::MakeClosedInterval(1024, 3023));
        partition.ZeroBlocks(TBlockRange32::MakeClosedInterval(5024, 5033));

        ui32 completionStatus = -1;

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvScanDiskCompleted: {
                        using TEv =
                            TEvPartitionPrivate::TEvScanDiskCompleted;
                        const auto* msg = event->Get<TEv>();
                        completionStatus = msg->GetStatus();
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        const auto checkScanDisk = [&] (ui32 blobsPerBatch) {
            completionStatus = -1;

            const auto response = partition.ScanDisk(blobsPerBatch);

            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionPrivate::EvScanDiskCompleted);
            runtime->DispatchEvents(options, TDuration::Seconds(1));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, completionStatus);

            const auto progress = partition.GetScanDiskStatus();
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                progress->Record.GetProgress().GetIsCompleted());
            UNIT_ASSERT_VALUES_EQUAL(
                progress->Record.GetProgress().GetTotal(),
                progress->Record.GetProgress().GetProcessed());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                progress->Record.GetProgress().GetBrokenBlobs().size());
        };

        checkScanDisk(5);
        partition.RebootTablet();
        checkScanDisk(100);
        partition.RebootTablet();
        checkScanDisk(1);
    }

    Y_UNIT_TEST(ShouldSelectTidyUpModeOnRestart)
    {
        for (const bool featureEnabled: {false, true}) {
            auto config = DefaultConfig();
            config.SetHDDCompactionType(NProto::CT_LOAD);
            config.SetHDDMaxBlobsPerRange(1000);
            config.SetAllowTidyUpPartitionMode(featureEnabled);
            config.SetHDDMaxBlobsPerRangeInTidyUpMode(1);
            config.SetCompactionGarbageThreshold(1000);
            config.SetCompactionRangeGarbageThreshold(1000);
            TTidyUpTestEnv env(config);
            auto& runtime = env.Runtime;
            TPartitionClient partition(*runtime);
            partition.WaitReady();
            partition.WriteBlocks(0, 1);
            partition.Flush();
            partition.WriteBlocks(1, 2);
            partition.Flush();
            bool completed = false;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (IsTidyUpCompleted(*event)) {
                        completed = true;
                    }
                    return false;
                });
            UNIT_ASSERT_VALUES_EQUAL(2, partition.GetBlobCount());
            env.Reboot(partition, featureEnabled);
            if (featureEnabled) {
                runtime->WaitFor("tidy-up completion", [&] { return completed; });
            } else {
                runtime->DispatchEvents({}, TDuration::Seconds(16));
            }
            UNIT_ASSERT_VALUES_EQUAL(featureEnabled, completed);
            UNIT_ASSERT_VALUES_EQUAL(
                featureEnabled ? 1 : 2, partition.GetBlobCount());
            if (!featureEnabled) {
                continue;
            }

            completed = false;
            runtime->DispatchEvents({}, TDuration::Seconds(16));
            UNIT_ASSERT(!completed);
            env.Reboot(partition, false);
            partition.WriteBlocks(2, 3);
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                partition.StatPartition()
                    ->Record.GetStats()
                    .GetFreshBlocksCount());
            partition.Flush();
            runtime->DispatchEvents({}, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(2, partition.GetBlobCount());
            UNIT_ASSERT(!completed);

            // A new tidy-up boot must reevaluate the existing ranges.
            env.Reboot(partition);
            runtime->WaitFor("tidy-up completion", [&] { return completed; });
            UNIT_ASSERT(completed);
            UNIT_ASSERT_VALUES_EQUAL(1, partition.GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(3), GetBlockContent(partition.ReadBlocks(2)));
        }
    }

    Y_UNIT_TEST(ShouldTriggerTidyUpWithoutChangingCompactionScores)
    {
        auto config = DefaultConfig();
        config.SetHDDCompactionType(NProto::CT_LOAD);
        config.SetHDDMaxBlobsPerRange(1000);
        config.SetAllowTidyUpPartitionMode(true);
        config.SetHDDMaxBlobsPerRangeInTidyUpMode(1);
        config.SetCompactionGarbageThreshold(1000);
        config.SetCompactionRangeGarbageThreshold(1000);
        TTidyUpTestEnv env(config);
        auto& runtime = env.Runtime;
        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(0, 1);
        partition.Flush();
        partition.WriteBlocks(1, 2);
        partition.Flush();
        const auto before = partition.GetCompactionCounters(0)->Counters;
        UNIT_ASSERT_VALUES_EQUAL(2, before.BlobCount);
        UNIT_ASSERT(before.CompactionScore.Score <= 0);

        TAutoPtr<IEventHandle> compaction;
        runtime->SetEventFilter(
            [&](auto&, auto& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvCompactionRequest)
                {
                    UNIT_ASSERT(
                        event
                            ->template Get<
                                TEvPartitionPrivate::TEvCompactionRequest>()
                            ->Mode == TEvPartitionPrivate::BlobCountCompaction);
                    compaction = event.Release();
                    return true;
                }
                return false;
            });
        for (const bool enabled: {true, false}) {
            compaction.Reset();
            env.Reboot(partition, enabled);
            if (enabled) {
                runtime->WaitFor("held tidy-up compaction", [&] { return bool(compaction); });
            } else {
                runtime->DispatchEvents({}, TDuration::Seconds(16));
            }
            UNIT_ASSERT_VALUES_EQUAL(enabled, bool(compaction));
            const auto after = partition.GetCompactionCounters(0)->Counters;
            UNIT_ASSERT_VALUES_EQUAL(before.BlobCount, after.BlobCount);
            UNIT_ASSERT_VALUES_EQUAL(
                before.CompactionScore.Score, after.CompactionScore.Score);
            UNIT_ASSERT_EQUAL(
                before.CompactionScore.Type, after.CompactionScore.Type);
        }
        runtime->SetEventFilter([](auto&, auto&) { return false; });
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2), GetBlockContent(partition.ReadBlocks(1)));
    }

    Y_UNIT_TEST(ShouldRestartWithoutTidyUpWhileTrimIsInFlight)
    {
        auto config = DefaultConfig();
        config.SetAllowTidyUpPartitionMode(true);
        config.SetFreshChannelWriteRequestsEnabled(true);
        TTidyUpTestEnv env(config);
        auto& runtime = env.Runtime;
        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(0, 1);
        TAutoPtr<IEventHandle> trim;
        bool completed = false;
        bool holdTrim = true;
        runtime->SetEventFilter(
            [&](auto&, auto& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvTrimFreshLogCompleted &&
                    holdTrim)
                {
                    trim = event.Release();
                    return true;
                }
                if (IsTidyUpCompleted(*event)) {
                    completed = true;
                }
                return false;
            });
        env.Reboot(partition);
        runtime->WaitFor("held trim completion", [&] { return bool(trim); });
        UNIT_ASSERT(trim);
        UNIT_ASSERT(!completed);
        holdTrim = false;
        trim.Reset();
        env.Reboot(partition, false);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(!completed);
        partition.WriteBlocks(1, 2);
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            partition.StatPartition()->Record.GetStats().GetFreshBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1), GetBlockContent(partition.ReadBlocks(0)));
    }

    Y_UNIT_TEST(ShouldTidyUpBelowMaintenanceThresholds)
    {
        const ui32 blockedEventTypes[] = {
            TEvPartitionPrivate::EvFlushRequest,
            TEvPartitionCommonPrivate::EvTrimFreshLogCompleted,
            TEvPartitionPrivate::EvCompactionRequest,
            TEvPartitionPrivate::EvCleanupRequest,
            TEvPartitionPrivate::EvCollectGarbageRequest};

        for (const ui32 blockedEventType: blockedEventTypes) {
            auto config = DefaultConfig();
            config.SetFreshChannelWriteRequestsEnabled(true);
            config.SetCleanupThreshold(1000);
            config.SetCollectGarbageThreshold(1000);
            config.SetHDDCompactionType(NProto::CT_LOAD);
            config.SetAllowTidyUpPartitionMode(true);
            config.SetHDDMaxBlobsPerRangeInTidyUpMode(1);
            config.SetHDDMaxBlobsPerRange(1000);
            config.SetCompactionGarbageThreshold(1000);
            config.SetCompactionRangeGarbageThreshold(1000);
            TTidyUpTestEnv env(config);
            auto& runtime = env.Runtime;
            TPartitionClient partition(*runtime);
            partition.WaitReady();

            // Leave obsolete blobs below the cleanup/GC thresholds and a small
            // fresh write below the flush threshold before restarting for GC.
            partition.WriteBlocks(0, 1);
            partition.Flush();
            partition.WriteBlocks(0, 2);
            partition.Flush();
            partition.WriteBlocks(1, 3);
            runtime->DispatchEvents({}, TDuration::Seconds(1));

            bool completed = false;
            ui32 compactions = 0;
            TAutoPtr<IEventHandle> blocked;
            bool holdOperation = true;
            bool startupGcCompleted = false;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvCompactionRequest)
                    {
                        ++compactions;
                    }
                    if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvCollectGarbageCompleted)
                    {
                        startupGcCompleted = true;
                    }
                    const bool isStartupGc =
                        blockedEventType ==
                            TEvPartitionPrivate::EvCollectGarbageRequest &&
                        !startupGcCompleted;
                    if (event->GetTypeRewrite() == blockedEventType &&
                        holdOperation && !isStartupGc)
                    {
                        blocked = event.Release();
                        return true;
                    }
                    if (IsTidyUpCompleted(*event)) {
                        completed = true;
                    }
                    return false;
                });
            env.Reboot(partition);
            runtime->WaitFor("held maintenance after startup GC", [&] {
                return startupGcCompleted && bool(blocked);
            });
            UNIT_ASSERT_C(blocked, blockedEventType);
            UNIT_ASSERT(!completed);
            holdOperation = false;
            runtime->Send(blocked.Release());
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return completed;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(10));
            UNIT_ASSERT(completed);
            UNIT_ASSERT_C(compactions, blockedEventType);
            const auto response = partition.StatPartition();
            UNIT_ASSERT_VALUES_EQUAL(
                0, response->Record.GetStats().GetFreshBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(
                0, response->Record.GetStats().GetCleanupQueueBytes());
            UNIT_ASSERT_VALUES_EQUAL(
                0, response->Record.GetStats().GetGarbageQueueSize());
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(2), GetBlockContent(partition.ReadBlocks(0)));
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(3), GetBlockContent(partition.ReadBlocks(1)));
        }
    }

    Y_UNIT_TEST(ShouldFinishTidyUpAfterDisablingThresholdOverrides)
    {
        TControlBoard controlBoard;
        auto config = DefaultConfig();
        config.SetAllowTidyUpPartitionMode(true);
        config.SetHDDMaxBlobsPerRangeInTidyUpMode(1);
        config.SetHDDMaxBlobsPerRange(1000);
        config.SetCleanupThreshold(1000);
        config.SetCollectGarbageThreshold(1000);
        config.SetCompactionGarbageThreshold(1000);
        config.SetCompactionRangeGarbageThreshold(1000);
        TTidyUpTestEnv env(config, 4096, {}, &controlBoard);
        auto& runtime = env.Runtime;
        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(0, 1);
        partition.Flush();
        partition.WriteBlocks(1, 2);
        partition.Flush();
        partition.WriteBlocks(2048, 3);
        partition.Flush();
        partition.WriteBlocks(2049, 4);
        partition.Flush();

        TAutoPtr<IEventHandle> compaction;
        bool completed = false;
        runtime->SetEventFilter(
            [&](auto&, auto& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvCompactionRequest)
                {
                    compaction = event.Release();
                    return true;
                }
                if (event->GetTypeRewrite() == TEvPartition::EvTidyUpCompleted)
                {
                    completed = true;
                }
                return false;
            });
        env.Reboot(partition);
        runtime->WaitFor("held tidy-up compaction", [&] { return bool(compaction); });
        UNIT_ASSERT(compaction);
        UNIT_ASSERT(!completed);

        TAtomic previousValue = {};
        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_AllowTidyUpPartitionMode", 0, previousValue));
        UNIT_ASSERT_VALUES_EQUAL(1, AtomicGet(previousValue));
        runtime->Send(compaction.Release());
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return completed;
        };
        runtime->DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(completed);
        UNIT_ASSERT(!compaction);
        const auto response = partition.StatPartition();
        UNIT_ASSERT(response->Record.GetStats().GetCleanupQueueBytes());
        partition.Cleanup();
        runtime->DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(
            partition.StatPartition()->Record.GetStats().GetGarbageQueueSize());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1), GetBlockContent(partition.ReadBlocks(0)));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2), GetBlockContent(partition.ReadBlocks(1)));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(3), GetBlockContent(partition.ReadBlocks(2048)));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(4), GetBlockContent(partition.ReadBlocks(2049)));
    }

    Y_UNIT_TEST(ShouldRespectMaxBlobsPerRangeInTidyUpMode)
    {
        struct TTestCase
        {
            NCloud::NProto::EStorageMediaKind MediaKind;
            NProto::ECompactionType CompactionType;
            ui32 MaxBlobs;
        };
        const TTestCase cases[] = {
            {NCloud::NProto::STORAGE_MEDIA_SSD, NProto::CT_LOAD, 0},
            {NCloud::NProto::STORAGE_MEDIA_HDD, NProto::CT_DEFAULT, 1},
            {NCloud::NProto::STORAGE_MEDIA_SSD, NProto::CT_DEFAULT, 2},
            {NCloud::NProto::STORAGE_MEDIA_HDD, NProto::CT_LOAD, 2},
        };
        for (const auto& test: cases) {
            auto config = DefaultConfig();
            config.SetWriteBlobThreshold(1);
            config.SetWriteBlobThresholdSSD(1);
            config.SetIncrementalCompactionEnabled(true);
            config.SetMaxSkippedBlobsDuringCompactionHDD(0);
            config.SetMaxSkippedBlobsDuringCompaction(0);
            config.SetTargetCompactionBytesPerOp(DefaultBlockSize);
            config.SetHDDMaxBlobsPerRange(1000);
            config.SetSSDMaxBlobsPerRange(1000);
            config.SetCompactionGarbageThreshold(1000);
            config.SetCompactionRangeGarbageThreshold(1000);
            config.SetHDDCompactionType(test.CompactionType);
            config.SetSSDCompactionType(test.CompactionType);
            config.SetAllowTidyUpPartitionMode(true);
            const bool isSSD =
                test.MediaKind == NCloud::NProto::STORAGE_MEDIA_SSD;
            config.SetSSDMaxBlobsPerRangeInTidyUpMode(
                isSSD ? test.MaxBlobs : 1000);
            config.SetHDDMaxBlobsPerRangeInTidyUpMode(
                isSSD ? 1000 : test.MaxBlobs);
            TTidyUpTestEnv env(
                config,
                1024,
                {.MediaKind = test.MediaKind});
            auto& runtime = env.Runtime;
            TPartitionClient partition(*runtime);
            partition.WaitReady();
            partition.WriteBlocks(0, 1);
            partition.Flush();
            partition.WriteBlocks(1, 2);
            partition.Flush();
            UNIT_ASSERT_VALUES_EQUAL(2, partition.GetBlobCount());
            bool completed = false;
            ui32 compactions = 0;
            ui64 tidyUpCompactions = 0;
            ui64 blobCountCompactions = 0;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvCompactionRequest)
                    {
                        UNIT_ASSERT(
                            event
                                ->template Get<
                                    TEvPartitionPrivate::
                                        TEvCompactionRequest>()
                                ->Mode == TEvPartitionPrivate::
                                              BlobCountCompaction);
                        ++compactions;
                    }
                    if (IsTidyUpCompleted(*event)) {
                        completed = true;
                    }
                    if (event->GetTypeRewrite() ==
                        TEvStatsService::EvVolumePartCounters)
                    {
                        const auto& counters = event
                            ->template Get<TEvStatsService::
                                TEvVolumePartCounters>()
                            ->DiskCounters->Cumulative;
                        tidyUpCompactions +=
                            counters.CompactionByTidyUp.Value;
                        blobCountCompactions +=
                            counters.CompactionByBlobCountPerDisk.Value;
                    }
                    return false;
                });
            env.Reboot(partition);
            runtime->WaitFor("tidy-up completion", [&] { return completed; });
            UNIT_ASSERT_VALUES_EQUAL(true, completed);
            partition.SendToPipe(std::make_unique<
                TEvPartitionPrivate::TEvUpdateCounters>());
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvStatsService::EvVolumePartCounters);
            runtime->DispatchEvents(options);
            UNIT_ASSERT_VALUES_EQUAL(
                compactions, tidyUpCompactions);
            UNIT_ASSERT_VALUES_EQUAL(0, blobCountCompactions);
            UNIT_ASSERT_VALUES_EQUAL(
                (test.MaxBlobs <= 1) ? 1 : 2,
                partition.GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(
                (test.MaxBlobs <= 1),
                compactions != 0);
        }
    }

    Y_UNIT_TEST(ShouldSelectFullCompactionDuringTidyUp)
    {
        for (const bool fullCompaction: {false, true}) {
            auto config = DefaultConfig();
            config.SetWriteBlobThreshold(1);
            config.SetIncrementalCompactionEnabled(true);
            config.SetMaxSkippedBlobsDuringCompactionHDD(1);
            config.SetTargetCompactionBytesPerOp(DefaultBlockSize);
            config.SetHDDCompactionType(NProto::CT_LOAD);
            config.SetHDDMaxBlobsPerRange(1000);
            config.SetCompactionGarbageThreshold(1000);
            config.SetCompactionRangeGarbageThreshold(1000);
            config.SetAllowTidyUpPartitionMode(true);
            config.SetUseFullCompactionInTidyUpMode(fullCompaction);
            config.SetHDDMaxBlobsPerRangeInTidyUpMode(2);
            TTidyUpTestEnv env(config);
            auto& runtime = env.Runtime;
            TPartitionClient partition(*runtime);
            partition.WaitReady();
            partition.WriteBlocks(0, 1);
            partition.Flush();
            partition.WriteBlocks(1, 2);
            partition.Flush();
            partition.WriteBlocks(2, 3);
            partition.Flush();

            bool completed = false;
            ui32 compactions = 0;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    compactions += event->GetTypeRewrite() ==
                                   TEvPartitionPrivate::EvCompactionRequest;
                    completed |= IsTidyUpCompleted(*event);
                    return false;
                });
            env.Reboot(partition);
            runtime->WaitFor("tidy-up completion", [&] { return completed; });
            UNIT_ASSERT(compactions);
            UNIT_ASSERT(completed);
            UNIT_ASSERT_VALUES_EQUAL(
                fullCompaction ? 1 : 2, partition.GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(2), GetBlockContent(partition.ReadBlocks(1)));
        }
    }

    Y_UNIT_TEST(ShouldWaitForStartupGcBeforeReportingTidyUpCompleted)
    {
        for (const bool disableThresholds: {false, true}) {
            TControlBoard controlBoard;
            auto config = DefaultConfig();
            config.SetAllowTidyUpPartitionMode(true);
            TTidyUpTestEnv env(config, 1024, {}, &controlBoard, true);
            auto& runtime = env.Runtime;
            TAutoPtr<IEventHandle> gcCompleted;
            ui32 gcReports = 0;
            ui32 tidyUpReports = 0;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvCollectGarbageCompleted)
                    {
                        gcCompleted = event.Release();
                        return true;
                    }
                    if (event->GetTypeRewrite() ==
                        TEvPartition::EvGarbageCollectorCompleted)
                    {
                        ++gcReports;
                    }
                    if (IsTidyUpCompleted(*event)) {
                        UNIT_ASSERT_VALUES_EQUAL(1, gcReports);
                        ++tidyUpReports;
                    }
                    return false;
                });
            TPartitionClient partition(*runtime);
            partition.WaitReady();
            runtime->WaitFor("held startup GC", [&] { return bool(gcCompleted); });
            UNIT_ASSERT(gcCompleted);
            UNIT_ASSERT_VALUES_EQUAL(0, gcReports);
            UNIT_ASSERT_VALUES_EQUAL(0, tidyUpReports);

            if (disableThresholds) {
                TAtomic previousValue = {};
                UNIT_ASSERT(!controlBoard.SetValue(
                    "BlockStore_AllowTidyUpPartitionMode", 0, previousValue));
                UNIT_ASSERT_VALUES_EQUAL(1, AtomicGet(previousValue));
            }
            // Include a periodic readiness check while startup GC is held.
            runtime->DispatchEvents({}, TDuration::Seconds(16));
            UNIT_ASSERT_VALUES_EQUAL(0, gcReports);
            UNIT_ASSERT_VALUES_EQUAL(0, tidyUpReports);

            runtime->Send(gcCompleted.Release());
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return tidyUpReports != 0;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(1, gcReports);
            UNIT_ASSERT_VALUES_EQUAL(1, tidyUpReports);
        }
    }

    Y_UNIT_TEST(ShouldSkipTidyUpOnlyForCheckpointsWithData)
    {
        for (const bool withoutData: {false, true}) {
            auto config = DefaultConfig();
            config.SetAllowTidyUpPartitionMode(true);
            config.SetHDDMaxBlobsPerRangeInTidyUpMode(1);
            config.SetHDDMaxBlobsPerRange(1000);
            config.SetCompactionGarbageThreshold(1000);
            config.SetCompactionRangeGarbageThreshold(1000);
            TTidyUpTestEnv env(config);
            auto& runtime = env.Runtime;
            TPartitionClient partition(*runtime);
            partition.WaitReady();
            partition.WriteBlocks(0, 1);
            partition.Flush();
            partition.CreateCheckpoint("checkpoint", "id", withoutData);
            partition.WriteBlocks(1, 2);
            partition.Flush();
            UNIT_ASSERT_VALUES_EQUAL(2, partition.GetBlobCount());

            TAutoPtr<IEventHandle> startupGc;
            ui32 gcReports = 0;
            ui32 tidyUpReports = 0;
            ui32 compactions = 0;
            bool holdGc = true;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (holdGc &&
                        event->GetTypeRewrite() ==
                            TEvPartitionPrivate::EvCollectGarbageCompleted)
                    {
                        startupGc = event.Release();
                        return true;
                    }
                    gcReports += event->GetTypeRewrite() ==
                                 TEvPartition::EvGarbageCollectorCompleted;
                    compactions += event->GetTypeRewrite() ==
                                   TEvPartitionPrivate::EvCompactionRequest;
                    if (IsTidyUpCompleted(*event)) {
                        UNIT_ASSERT_VALUES_EQUAL(1, gcReports);
                        ++tidyUpReports;
                    }
                    return false;
                });
            env.Reboot(partition);
            runtime->WaitFor("held startup GC", [&] { return bool(startupGc); });
            UNIT_ASSERT(startupGc);
            runtime->DispatchEvents({}, TDuration::Seconds(16));
            UNIT_ASSERT_VALUES_EQUAL(0, tidyUpReports);
            if (!withoutData) {
                UNIT_ASSERT_VALUES_EQUAL(0, compactions);
                UNIT_ASSERT_VALUES_EQUAL(2, partition.GetBlobCount());
            }

            holdGc = false;
            runtime->Send(startupGc.Release());
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return tidyUpReports != 0;
            };
            runtime->DispatchEvents(options, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(1, tidyUpReports);
            UNIT_ASSERT_VALUES_EQUAL(
                withoutData ? 1 : 2, partition.GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(withoutData, compactions != 0);
            if (!withoutData) {
                UNIT_ASSERT_VALUES_EQUAL(
                    GetBlockContent(1),
                    GetBlockContent(partition.ReadBlocks(0, "checkpoint")));
            }
            runtime->DispatchEvents({}, TDuration::Seconds(16));
            UNIT_ASSERT_VALUES_EQUAL(1, tidyUpReports);
        }
    }

    Y_UNIT_TEST(ShouldReportStartupGcOnceRegardlessOfTidyUpMode)
    {
        for (const bool enabled: {false, true}) {
            auto config = DefaultConfig();
            config.SetAllowTidyUpPartitionMode(enabled);
            TTidyUpTestEnv env(config, 1024, {}, nullptr, enabled);
            auto& runtime = env.Runtime;
            ui32 gcReports = 0;
            ui32 tidyUpReports = 0;
            runtime->SetEventFilter(
                [&](auto&, auto& event)
                {
                    gcReports += event->GetTypeRewrite() ==
                                 TEvPartition::EvGarbageCollectorCompleted;
                    tidyUpReports += IsTidyUpCompleted(*event);
                    return false;
                });
            TPartitionClient partition(*runtime);
            partition.WaitReady();
            runtime->WaitFor("startup reports", [&] { return gcReports == 1 && (!enabled || tidyUpReports == 1); });
            UNIT_ASSERT_VALUES_EQUAL(1, gcReports);
            UNIT_ASSERT_VALUES_EQUAL(enabled ? 1 : 0, tidyUpReports);
            partition.CollectGarbage();
            UNIT_ASSERT_VALUES_EQUAL(1, gcReports);
            UNIT_ASSERT_VALUES_EQUAL(enabled ? 1 : 0, tidyUpReports);
        }
    }

    Y_UNIT_TEST(ShouldFirstGarbageCollectionFlagReboot)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        bool garbageCollectorFinished = false;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartition::EvGarbageCollectorCompleted: {
                        garbageCollectorFinished = true;
                        break;
                    }
                }
                return false;
            }
        );
        partition.WaitReady();

        UNIT_ASSERT(garbageCollectorFinished);

        garbageCollectorFinished = false;

        partition.CollectGarbage();
        UNIT_ASSERT(!garbageCollectorFinished);
    }

    Y_UNIT_TEST(ShouldWriteBlocksWhenAddingUnconfirmedBlobs)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        bool dropAddConfirmedBlobs = false;

        runtime->SetObserverFunc([&] (auto& event) {
            switch (event->GetTypeRewrite()) {
                case TEvPartitionPrivate::EvAddConfirmedBlobsRequest: {
                    if (dropAddConfirmedBlobs) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(11, 0);
        partition.CreateCheckpoint("checkpoint");

        partition.WriteBlocks(10, 1);
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetConfirmedBlobCount());
        }
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(10))
        );

        dropAddConfirmedBlobs = true;
        partition.WriteBlocks(11, 2);

        {
            // can't read unconfirmed range
            partition.SendReadBlocksRequest(11);
            auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
        }

        {
            // can't describe unconfirmed range
            partition.SendDescribeBlocksRequest(TBlockRange32::WithLength(11, 1), "");
            auto response =
                partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
        }

        {
            // can't do GetChangedBlocks on unconfirmed range
            partition.SendGetChangedBlocksRequest(
                TBlockRange32::WithLength(11, 1),
                "checkpoint",
                "",
                false);
            auto response =
                partition.RecvResponse<TEvService::TEvGetChangedBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
        }

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetConfirmedBlobCount());
        }

        // but we can work with other ranges
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(10))
        );
        partition.DescribeBlocks(TBlockRange32::WithLength(10, 1), "");
        partition.GetChangedBlocks(TBlockRange32::WithLength(10, 1), "checkpoint", "", false);

        // older commits are also available even when range overlaps with
        // unconfirmed blobs
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(0),
            GetBlockContent(partition.ReadBlocks(11, "checkpoint"))
        );
        partition.DescribeBlocks(TBlockRange32::WithLength(11, 1), "checkpoint");
        partition.GetChangedBlocks(TBlockRange32::WithLength(11, 1), "", "checkpoint", false);

        dropAddConfirmedBlobs = false;
        partition.RebootTablet();
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(11))
        );

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetConfirmedBlobCount());
        }
    }

    Y_UNIT_TEST(ShouldCompactAfterAddingConfirmedBlobs)
    {
        auto config = DefaultConfig();
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);

        TAutoPtr<IEventHandle> addConfirmedBlobs;
        bool interceptAddConfirmedBlobs = true;

        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvAddConfirmedBlobsRequest: {
                        if (interceptAddConfirmedBlobs) {
                            UNIT_ASSERT(!addConfirmedBlobs);
                            addConfirmedBlobs = event.Release();
                            return true;
                        }
                        break;
                    }
                }

                return false;
            }
        );

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 2);
        UNIT_ASSERT(addConfirmedBlobs);

        partition.SendCompactionRequest();
        // wait for compaction to be queued
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        interceptAddConfirmedBlobs = false;
        runtime->Send(addConfirmedBlobs.Release());

        {
            auto compactResponse = partition.RecvCompactionResponse();
            // should fail on S_ALREADY and S_FALSE to ensure that compaction
            // was really taken place here
            UNIT_ASSERT_VALUES_EQUAL(S_OK, compactResponse->GetStatus());
        }
    }

    Y_UNIT_TEST(ShouldConfirmBlobs)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        bool dropAddConfirmedBlobs = false;
        bool spoofWriteBlobs = false;

        runtime->SetObserverFunc([&] (auto& event) {
            switch (event->GetTypeRewrite()) {
                case TEvPartitionPrivate::EvAddConfirmedBlobsRequest: {
                    if (dropAddConfirmedBlobs) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }

                case TEvPartitionCommonPrivate::EvWriteBlobRequest: {
                    if (spoofWriteBlobs) {
                        auto response =
                            std::make_unique<TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                        response->BlockChecksums.resize(1);
                        runtime->Send(new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0,  // flags
                            0
                        ), 0);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(11, 1);

        dropAddConfirmedBlobs = true;
        spoofWriteBlobs = true;
        partition.WriteBlocks(11, 2);
        partition.SendReadBlocksRequest(11);
        auto response = partition.RecvReadBlocksResponse();
        // can't read unconfirmed range
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());

        dropAddConfirmedBlobs = false;
        partition.RebootTablet();

        // check that we are not affected by previous write
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1),
            GetBlockContent(partition.ReadBlocks(11))
        );
    }

    Y_UNIT_TEST(ShouldLimitUnconfirmedBlobCount)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        config.SetUnconfirmedBlobCountHardLimit(1);
        auto runtime = PrepareTestActorRuntime(config);

        runtime->SetObserverFunc([&] (auto& event) {
            switch (event->GetTypeRewrite()) {
                case TEvPartitionPrivate::EvAddConfirmedBlobsRequest: {
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(10, 1);
        {
            // can't read unconfirmed range
            partition.SendReadBlocksRequest(10);
            auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetError().GetCode());
        }

        // but next blob should be added bypassing 'unconfirmed blobs' feature
        partition.WriteBlocks(11, 2);
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(11))
        );
    }

    class TStatsChecker
    {
    private:
        ui64 RealWriteBlocksCount = 0;
        ui64 RealReadBlocksCount = 0;
        ui64 WriteBlocksCount = 0;
        ui64 ReadBlocksCount = 0;

    public:
        TStatsChecker() = default;

        void CheckStats(
            const NProto::TVolumeStats& stats,
            const ui64 realReadBlocksCount,
            const ui64 realWriteBlocksCount,
            const ui64 readBlocksCount,
            const ui64 writeBlocksCount)
        {
            RealReadBlocksCount += realReadBlocksCount;
            RealWriteBlocksCount += realWriteBlocksCount;
            ReadBlocksCount += readBlocksCount;
            WriteBlocksCount += writeBlocksCount;
            UNIT_ASSERT_VALUES_EQUAL(
                ReadBlocksCount, stats.GetSysReadCounters().GetBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(
                WriteBlocksCount, stats.GetSysWriteCounters().GetBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(
                RealReadBlocksCount,
                stats.GetRealSysReadCounters().GetBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(
                RealWriteBlocksCount,
                stats.GetRealSysWriteCounters().GetBlocksCount());
        }
    };

    Y_UNIT_TEST(CheckRealSysCountersDuringCompaction)
    {
        TStatsChecker statsChecker;
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1_MB);
        config.SetBlobPatchingEnabled(true);
        config.SetHDDMaxBlobsPerRange(999);
        config.SetSSDMaxBlobsPerRange(999);
        config.SetCompactionGarbageThreshold(999);
        config.SetCompactionRangeGarbageThreshold(999);
        auto runtime = PrepareTestActorRuntime(
            config,
            MaxPartitionBlocksCount
        );

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 301), 2);

        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Sys counter increased by "reading" 1024 - 301 UnchangedBlocks
            // Both counters increased by reading and writing 301 ChangedBlocks
            // from blobstorage
            statsChecker.CheckStats(stats, 301, 301, 1024, 1024);
        }

        partition.WriteBlocks(TBlockRange32::WithLength(0, 256), 3);

        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Sys counter increased by "reading" 768 UnchangedBlocks
            // Both counters increased by "reading" 256 ChangedBlocks
            // from blobstorage
            statsChecker.CheckStats(stats, 256, 256, 1024, 1024);
        }

        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(5, 14), 4);

        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Blob wasn't written to BlobStorage, so counters don't change
            statsChecker.CheckStats(stats, 0, 0, 0, 0);
        }

        partition.Flush();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Flush writes to BlobStorage blocks from FreshBlocks,
            // so all counters increase by blocks count
            statsChecker.CheckStats(stats, 0, 10, 0, 10);
        }
        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Sys counter increased by writing and reading whole blob of size
            // 1024. Real counter increased by 10 patchong blocks
            statsChecker.CheckStats(stats, 10, 10, 1024, 1024);
        }
    }

    Y_UNIT_TEST(CheckRealSysCountersDuringIncrementalCompaction)
    {
        TStatsChecker statsChecker;
        auto config = DefaultConfig();
        config.SetBlobPatchingEnabled(true);
        config.SetWriteBlobThresholdSSD(1);   // disable FreshBlocks
        config.SetIncrementalCompactionEnabled(true);
        config.SetSSDMaxBlobsPerRange(4);
        config.SetMaxSkippedBlobsDuringCompaction(1);
        config.SetTargetCompactionBytesPerOp(64_KB);

        auto runtime = PrepareTestActorRuntime(
            config,
            MaxPartitionBlocksCount,
            {},
            {.MediaKind = NCloud::NProto::STORAGE_MEDIA_SSD});

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);
        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(2, 12), 2);
        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(10, 20), 3);

        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Incremental compaction divided data into two parts,
            // and compacted to one blob only small of them
            statsChecker.CheckStats(stats, 19, 19, 19, 19);
        }

        partition.WriteBlocks(TBlockRange32::MakeClosedInterval(7, 15), 4);
        partition.Compaction();
        partition.Cleanup();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // Sys counters count whole blob, real sys counters count only
            // patches. Incremental compaction doesn't read the biggest blob.
            statsChecker.CheckStats(stats, 9, 9, 19, 19);
        }
    }

    template <typename FSend, typename FReceive>
    void DoShouldReportLongRunningBlobOperations(
        FSend sendRequest,
        FReceive receiveResponse,
        TEvPartitionCommonPrivate::TEvLongRunningOperation::EOperation
            expectedOperation,
        bool killPartition)
    {
        auto config = DefaultConfig();

        TTestPartitionInfo testPartitionInfo;
        testPartitionInfo.MediaKind = NCloud::NProto::STORAGE_MEDIA_SSD;
        auto runtime = PrepareTestActorRuntime(
            config,
            1024,
            {},
            testPartitionInfo,
            {},
            EStorageAccessMode::Default);

        // Enable Schedule for all actors!!!
        runtime->SetRegistrationObserverFunc(
            [](auto& runtime, const auto& parentId, const auto& actorId)
            {
                Y_UNUSED(parentId);
                runtime.EnableScheduleForActor(actorId);
            });

        // Make partition client.
        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(TBlockRange32::WithLength(0, 255));

        // Make handler for stealing nested messages
        std::vector<std::unique_ptr<IEventHandle>> stolenRequests;
        auto requestThief = [&](TAutoPtr<IEventHandle>& event)
        {
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvGetResult:
                case TEvBlobStorage::EvPutResult: {
                    stolenRequests.push_back(
                        std::unique_ptr<IEventHandle>{event.Release()});
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        // Make handler for intercepting EvLongRunningOperation message.
        // Attention! counters will be doubled, because we will intercept the
        // requests sent to TPartitionActor and TVolumeActor.
        ui32 longRunningBeginCount = 0;
        ui32 longRunningFinishCount = 0;
        ui32 longRunningPingCount = 0;
        ui32 longRunningCanceledCount = 0;

        auto takeCounters = [&](TAutoPtr<IEventHandle>& event)
        {
            using TEvLongRunningOperation =
                TEvPartitionCommonPrivate::TEvLongRunningOperation;
            using EReason = TEvLongRunningOperation::EReason;

            if (event->GetTypeRewrite() ==
                TEvPartitionCommonPrivate::EvLongRunningOperation)
            {
                auto* msg = event->Get<TEvLongRunningOperation>();

                UNIT_ASSERT_VALUES_EQUAL(expectedOperation, msg->Operation);

                switch (msg->Reason) {
                    case EReason::LongRunningDetected:
                        if (msg->FirstNotify) {
                            longRunningBeginCount++;
                        } else {
                            longRunningPingCount++;
                        }
                        break;
                    case EReason::FinishedOk:
                        longRunningFinishCount++;
                        break;
                    case EReason::Cancelled:
                        longRunningCanceledCount++;
                        break;
                }
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        };

        // Ready to postpone request.
        runtime->SetObserverFunc(requestThief);

        // Starting the execution of the request. It won't
        // be finished since we stole it EvPutResult message.
        sendRequest(partition);
        runtime->DispatchEvents({}, TDuration());
        UNIT_ASSERT_VALUES_UNEQUAL(0, stolenRequests.size());

        // Ready to check counters.
        runtime->SetObserverFunc(takeCounters);

        // Wait for EvLongRunningOperation arrived.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionCommonPrivate::EvLongRunningOperation);
            runtime->AdvanceCurrentTime(TDuration::Seconds(60));
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        // Wait #1 for EvLongRunningOperation ping arrived.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionCommonPrivate::EvLongRunningOperation);
            runtime->AdvanceCurrentTime(TDuration::Seconds(60));
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        // Wait #2 for EvLongRunningOperation ping arrived.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionCommonPrivate::EvLongRunningOperation);
            runtime->AdvanceCurrentTime(TDuration::Seconds(60));
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        if (killPartition) {
            partition.KillTablet();
        } else {
            // Returning stolen requests to complete the execution of the
            // request.
            for (auto& request: stolenRequests) {
                runtime->Send(request.release());
            }
        }

        // Wait for EvLongRunningOperation (finish or cancel) arrival.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionCommonPrivate::EvLongRunningOperation);
            runtime->AdvanceCurrentTime(TDuration::Seconds(60));
            runtime->DispatchEvents(options, TDuration::Seconds(1));
        }

        // Wait for background operations completion.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        // Check request completed.
        {
            auto response = receiveResponse(partition);
            UNIT_ASSERT_VALUES_EQUAL_C(
                killPartition ? E_REJECTED : S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }
        // Wait for EvVolumePartCounters arrived.
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvStatsService::EvVolumePartCounters);
            runtime->DispatchEvents(options);

            UNIT_ASSERT_VALUES_EQUAL(2, longRunningBeginCount);
            UNIT_ASSERT_VALUES_EQUAL(4, longRunningPingCount);
            UNIT_ASSERT_VALUES_EQUAL(
                killPartition ? 0 : 2,
                longRunningFinishCount);
            UNIT_ASSERT_VALUES_EQUAL(
                killPartition ? 2 : 0,
                longRunningCanceledCount);
        }

        if (!killPartition) {
            // smoke test for monpage
            auto channelsTab = partition.RemoteHttpInfo(
                BuildRemoteHttpQuery(TestTabletId, {}, "Channels"),
                HTTP_METHOD::HTTP_METHOD_GET);

            UNIT_ASSERT_C(channelsTab->Html.Contains("svg"), channelsTab->Html);
        }
    }

    Y_UNIT_TEST(ShouldReportLongRunningReadBlobOperations)
    {
        auto sendRequest = [](TPartitionClient& partition)
        {
            partition.SendReadBlocksRequest(0);
        };
        auto receiveResponse = [](TPartitionClient& partition)
        {
            return partition.RecvReadBlocksResponse();
        };

        DoShouldReportLongRunningBlobOperations(
            sendRequest,
            receiveResponse,
            TEvPartitionCommonPrivate::TEvLongRunningOperation::EOperation::
                ReadBlob,
            false);
    }

    Y_UNIT_TEST(ShouldReportLongRunningWriteBlobOperations)
    {
        auto sendRequest = [](TPartitionClient& partition)
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 255));
        };
        auto receiveResponse = [](TPartitionClient& partition)
        {
            return partition.RecvWriteBlocksResponse();
        };

        DoShouldReportLongRunningBlobOperations(
            sendRequest,
            receiveResponse,
            TEvPartitionCommonPrivate::TEvLongRunningOperation::EOperation::
                WriteBlob,
            false);
    }

    Y_UNIT_TEST(ShouldReportLongRunningReadBlobOperationCancel)
    {
        auto sendRequest = [](TPartitionClient& partition)
        {
            partition.SendReadBlocksRequest(0);
        };
        auto receiveResponse = [](TPartitionClient& partition)
        {
            return partition.RecvReadBlocksResponse();
        };

        DoShouldReportLongRunningBlobOperations(
            sendRequest,
            receiveResponse,
            TEvPartitionCommonPrivate::TEvLongRunningOperation::EOperation::
                ReadBlob,
            true);
    }

    Y_UNIT_TEST(ShouldReportLongRunningWriteBlobOperationCancel)
    {
        auto sendRequest = [](TPartitionClient& partition)
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 255));
        };
        auto receiveResponse = [](TPartitionClient& partition)
        {
            return partition.RecvWriteBlocksResponse();
        };

        DoShouldReportLongRunningBlobOperations(
            sendRequest,
            receiveResponse,
            TEvPartitionCommonPrivate::TEvLongRunningOperation::EOperation::
                WriteBlob,
            true);
    }

    void EnableReadBlobCorruption(
        TTestActorRuntime& runtime,
        ui16 checkedOffset = InvalidBlobOffset)
    {
        TVector<ui16> blobOffsets;

        runtime.SetEventFilter([=] (
            TTestActorRuntimeBase& runtime,
            TAutoPtr<IEventHandle>& event) mutable
        {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvPartitionCommonPrivate::EvReadBlobRequest: {
                    using TEv =
                        TEvPartitionCommonPrivate::TEvReadBlobRequest;
                    auto* msg = event->Get<TEv>();
                    blobOffsets = msg->BlobOffsets;

                    break;
                }
                case TEvBlobStorage::EvGetResult: {
                    auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                    UNIT_ASSERT(!blobOffsets.empty());
                    if (checkedOffset == InvalidBlobOffset
                            || blobOffsets[0] == checkedOffset)
                    {
                        auto& rope = msg->Responses[0].Buffer;
                        auto dst = rope.begin();
                        char* to = const_cast<char*>(dst.ContiguousData());
                        memset(to, 0, dst.ContiguousSize());
                    }

                    break;
                }
            }

            return false;
        });
    }

    Y_UNIT_TEST(ShouldDetectBlockCorruptionInBlobs)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto config = DefaultConfig();
        config.SetCheckBlockChecksumsInBlobsUponRead(true);
        auto runtime = PrepareTestActorRuntime(config, blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 1024);
        partition.WriteBlocks(range, 1);

        EnableReadBlobCorruption(*runtime, 0);

        // direct read should fail
        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize));
            partition.SendReadBlocksLocalRequest(range, std::move(sglist));
            auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
        }

        // compaction should also run into the same corrupt block and fail
        {
            partition.SendCompactionRequest(0);
            auto response = partition.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
        }

        const auto smallRange = TBlockRange32::WithLength(0, 1);
        partition.WriteBlocks(smallRange, 1);

        // data was rewritten - compaction shouldn't see blobOffset 0 anymore
        // => compaction won't read any corrupt data and should succeed
        {
            partition.SendCompactionRequest(0);
            auto response = partition.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        partition.Flush();

        // but now compaction should fail because we again corrupted a blob -
        // this time we corrupted the blob written by Flush
        {
            partition.SendCompactionRequest(0);
            auto response = partition.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldDetectBlockCorruptionInBlobsWhenAddingUnconfirmedBlobs)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto config = DefaultConfig();
        config.SetCheckBlockChecksumsInBlobsUponRead(true);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config, blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 1024);
        partition.WriteBlocks(range, 1);

        EnableReadBlobCorruption(*runtime);

        // direct read should fail
        TVector<TString> blocks;
        auto sglist = ResizeBlocks(
            blocks,
            range.Size(),
            TString::TUninitialized(DefaultBlockSize));
        partition.SendReadBlocksLocalRequest(range, std::move(sglist));
        auto response = partition.RecvReadBlocksLocalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldProperlyCalculateBlockChecksumsForBatchedWrites)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto config = DefaultConfig();
        // enabling batching + checksum checks
        config.SetCheckBlockChecksumsInBlobsUponRead(true);
        config.SetWriteRequestBatchingEnabled(true);
        // removing the dependency on the current defaults
        config.SetWriteBlobThreshold(128_KB);
        config.SetMaxBlobRangeSize(128_MB);
        // disabling flush
        config.SetFlushThresholdHDD(1_GB);
        // enabling fresh channel writes to make stats check a bit more
        // convenient
        config.SetFreshChannelWriteRequestsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config, blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        std::unique_ptr<IEventHandle> processQueue;
        bool intercept = true;

        runtime->SetEventFilter([&] (
            TTestActorRuntimeBase& runtime,
            TAutoPtr<IEventHandle>& event)
        {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvPartitionPrivate::EvProcessWriteQueue: {
                    if (intercept) {
                        processQueue.reset(event.Release());
                        intercept = false;

                        return true;
                    }

                    break;
                }
            }

            return false;
        });

        // the following 14 blocks get batched into mixed blob 1
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(208792, 1),
            'a');
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(208796, 1),
            'b');
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(208799, 1),
            'c');
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(208864, 1),
            'd');
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(208866, 10),
            'e');
        // the following 17 blocks get batched into mixed blob 2
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(251925, 17),
            'f');
        // and the remaining block goes to fresh blocks
        partition.SendWriteBlocksRequest(
            TBlockRange32::WithLength(800000, 1),
            'g');

        runtime->DispatchEvents({}, TDuration::Seconds(2));
        runtime->Send(processQueue.release());
        partition.RecvWriteBlocksResponse();

        // checking that mixed batching has actually worked
        {
            const auto stats = partition.StatPartition()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(31, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetFreshBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetFreshBlocksCount());
        }

        // checking that we don't run into a failed checksum check upon read
        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                1024,
                TString::TUninitialized(DefaultBlockSize));
            partition.SendReadBlocksLocalRequest(
                TBlockRange32::WithLength(208792, 1024),
                std::move(sglist));
            auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        EnableReadBlobCorruption(*runtime);

        // checking that we actually saved the checksums
        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                1024,
                TString::TUninitialized(DefaultBlockSize));
            partition.SendReadBlocksLocalRequest(
                TBlockRange32::WithLength(208792, 1024),
                std::move(sglist));
            auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldCancelRequestsOnTabletRestart)
    {
        constexpr ui32 blockCount = 1024 * 1024;
        auto runtime = PrepareTestActorRuntime({}, blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 1024);
        partition.SendWriteBlocksRequest(range, 1);

        bool putSeen = false;
        runtime->SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvPutResult: {
                    putSeen = true;
                    return true;
                }
            }

            return false;
        });

        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return putSeen;
        };
        runtime->DispatchEvents(options);

        partition.RebootTablet();

        auto response = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(
            "tablet is shutting down",
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldBatchSmallWritesToFreshChannelIfThresholdNotExceeded)
    {
        NProto::TStorageServiceConfig config;
        config.SetWriteRequestBatchingEnabled(true);
        config.SetWriteBlobThreshold(2_MB);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const ui32 blockCount = 500;
        runtime->SetObserverFunc(
            PartitionBatchWriteCollector(*runtime, blockCount));

        for (ui32 i = 0; i < blockCount; ++i) {
            partition.SendWriteBlocksRequest(i, i);
        }

        for (ui32 i = 0; i < blockCount; ++i) {
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        auto response = partition.StatPartition();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(blockCount, stats.GetFreshBlocksCount());

        // checking that drain-related counters are in a consistent state
        partition.Drain();
    }

    Y_UNIT_TEST(ShouldWriteToMixedChannelOnHddIfThresholdExceeded)
    {
        auto config = DefaultConfig();
        config.SetWriteRequestBatchingEnabled(true);
        config.SetWriteBlobThreshold(3_MB);
        config.SetWriteMixedBlobThresholdHDD(512_KB);

        auto runtime = PrepareTestActorRuntime(
            config,
            4096,
            {},
            {.MediaKind = NCloud::NProto::STORAGE_MEDIA_HYBRID});

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 100));
        partition.WriteBlocks(TBlockRange32::WithLength(512, 512));
        partition.WriteBlocks(TBlockRange32::WithLength(2048, 1024));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(100, stats.GetFreshBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(512, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1024, stats.GetMergedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldNotHangWhenConsecutiveReadBlobErrorsHappen)
    {
        auto config = DefaultConfig();
        config.SetMaxIORequestsInFlight(10);
        config.SetMaxReadBlobErrorsBeforeSuicide(1000);

        auto runtime = PrepareTestActorRuntime(config, 2048);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvGetResult: {
                    auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                    msg->Status = NKikimrProto::ERROR;
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        partition.WriteBlocks(TBlockRange32::WithLength(0, 777), 1);

        for (int i = 0; i < 100; i++) {
            partition.SendReadBlocksRequest(TBlockRange32::WithLength(0, 777));
            auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldNotHangWhenConsecutiveWriteBlobErrorsHappen)
    {
        auto config = DefaultConfig();
        config.SetMaxIORequestsInFlight(10);
        config.SetMaxWriteBlobErrorsBeforeSuicide(1000);

        auto runtime = PrepareTestActorRuntime(config, 2048);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvPutResult: {
                    auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                    msg->Status = NKikimrProto::ERROR;
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        for (int i = 0; i < 100; i++) {
            partition.SendWriteBlocksRequest(TBlockRange32::WithLength(0, 777));
            auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldReturnBlobsIdsOfFailedBlobsDuringReadIfRequested)
    {
        constexpr ui32 blobCount = 4;
        constexpr ui32 blockCount = 512 * blobCount;

        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(100_KB);
        auto runtime = PrepareTestActorRuntime(config, MaxPartitionBlocksCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        {
            ui32 current_offset = 0;
            for (ui32 i = 0; i < blobCount; ++i) {
                const auto blockRange =
                    TBlockRange32::WithLength(current_offset, 512);
                partition.WriteBlocks(blockRange, 1);
                current_offset += 512;
            }
        }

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

        TGuardedBuffer<TString> Buffer = TGuardedBuffer(
            TString::Uninitialized(blockCount * DefaultBlockSize));
        auto sgList = Buffer.GetGuardedSgList();
        auto sgListOrError =
            SgListNormalize(sgList.Acquire().Get(), DefaultBlockSize);

        UNIT_ASSERT(!HasError(sgListOrError));

        auto request = partition.CreateReadBlocksLocalRequest(
            TBlockRange32::WithLength(0, blockCount),
            sgListOrError.ExtractResult());

        request->Record.ShouldReportFailedRangesOnFailure = true;

        partition.SendToPipe(std::move(request));

        auto response = partition.RecvReadBlocksLocalResponse();
        UNIT_ASSERT_VALUES_UNEQUAL(S_OK, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            blobCount,
            response->Record.FailInfo.FailedRanges.size());
    }

    struct TReadActorEventLog
    {
        std::optional<NKikimr::TLogoBlobID> FailedBlobId;
        TActorId ReadActorId;
        TString Events;
    };

    // Answers the first ReadBlob request with an error right away, so the
    // failed read finishes before everything else the read actor waits for.
    void FailFirstBlobRead(
        TTestActorRuntime& runtime,
        TReadActorEventLog& log)
    {
        runtime.SetEventFilter(
            [&log](
                TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>& event)
            {
                using TReadBlobRequest =
                    TEvPartitionCommonPrivate::TEvReadBlobRequest;
                using TReadBlobResponse =
                    TEvPartitionCommonPrivate::TEvReadBlobResponse;

                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvReadBlobRequest: {
                        if (log.FailedBlobId) {
                            break;
                        }
                        log.FailedBlobId =
                            event->Get<TReadBlobRequest>()->BlobId;
                        log.ReadActorId = event->Sender;

                        runtime.Send(
                            new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                new TReadBlobResponse(MakeError(
                                    E_IO,
                                    "Simulated blob read failure")),
                                0,   // flags
                                event->Cookie),
                            0,       // senderNodeIndex
                            true);   // viaActorSystem
                        return true;
                    }
                    case TEvPartitionCommonPrivate::EvReadBlobResponse: {
                        const auto* msg = event->Get<TReadBlobResponse>();
                        log.Events += HasError(msg->GetError()) ? 'F' : 'R';
                        break;
                    }
                    case TEvPartitionCommonPrivate::TEvDescribeBlocksCompleted::
                        EventType: {
                        if (event->Recipient == log.ReadActorId) {
                            log.Events += 'D';
                        }
                        break;
                    }
                }
                return false;
            });
    }

    std::unique_ptr<TEvService::TEvReadBlocksLocalResponse>
    ReadReportingFailedBlobs(
        TPartitionClient& partition,
        const TBlockRange32& range)
    {
        TVector<TString> blocks;
        auto request = partition.CreateReadBlocksLocalRequest(
            range,
            ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize)));
        request->Record.ShouldReportFailedRangesOnFailure = true;

        partition.SendToPipe(std::move(request));
        return partition.RecvReadBlocksLocalResponse();
    }

    Y_UNIT_TEST(ShouldReportFailedBlobIfOnlyFirstBlobReadFails)
    {
        constexpr ui32 blobCount = 4;
        constexpr ui32 blobBlockCount = 512;

        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(100_KB);
        auto runtime = PrepareTestActorRuntime(config, MaxPartitionBlocksCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        for (ui32 i = 0; i < blobCount; ++i) {
            partition.WriteBlocks(
                TBlockRange32::WithLength(i * blobBlockCount, blobBlockCount),
                1);
        }

        TReadActorEventLog log;
        FailFirstBlobRead(*runtime, log);

        const auto response = ReadReportingFailedBlobs(
            partition,
            TBlockRange32::WithLength(0, blobCount * blobBlockCount));

        UNIT_ASSERT_VALUES_EQUAL("FRRR", log.Events);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_IO,
            response->GetStatus(),
            response->GetErrorReason());
        const auto& failedRanges = response->Record.FailInfo.FailedRanges;
        UNIT_ASSERT_VALUES_EQUAL(1, failedRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(log.FailedBlobId->ToString(), failedRanges[0]);
    }

    Y_UNIT_TEST(ShouldReportFailedOverlayBlobIfBaseDiskHasNoBlobsInRange)
    {
        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2);
        auto& runtime = *partitionWithRuntime.Runtime;
        auto& partition = *partitionWithRuntime.Partition;

        partition.WriteBlocks(TBlockRange32::WithLength(0, 512), 1);

        TReadActorEventLog log;
        FailFirstBlobRead(runtime, log);

        const auto response = ReadReportingFailedBlobs(
            partition,
            TBlockRange32::WithLength(0, 1024));

        UNIT_ASSERT_VALUES_EQUAL("FD", log.Events);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_IO,
            response->GetStatus(),
            response->GetErrorReason());
        const auto& failedRanges = response->Record.FailInfo.FailedRanges;
        UNIT_ASSERT_VALUES_EQUAL(1, failedRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(log.FailedBlobId->ToString(), failedRanges[0]);
    }

    Y_UNIT_TEST(ShouldRejectWriteIfCompactionMapIsNotLoaded)
    {
        auto config = DefaultConfig();
        config.SetMaxCompactionRangesLoadingPerTx(1);

        auto runtime = PrepareTestActorRuntime(config, 1024);

        TAutoPtr<IEventHandle> capturedLoadCMRequest;
        runtime->SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvLoadCompactionMapChunkRequest: {
                        UNIT_ASSERT(!capturedLoadCMRequest);
                        capturedLoadCMRequest = event.Release();
                        return true;
                    }
                }
                return false;
            }
        );

        TPartitionClient partition(*runtime);

        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        UNIT_ASSERT(capturedLoadCMRequest);
        runtime->Send(capturedLoadCMRequest.Release());

        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(0, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }
    }

    Y_UNIT_TEST(ShouldEnqueueCompactionAfterCompactionMapLoaded)
    {
        static constexpr ui32 compactionThreshold = 4;

        auto config = DefaultConfig();
        config.SetSSDMaxBlobsPerRange(compactionThreshold);
        config.SetHDDMaxBlobsPerRange(compactionThreshold);
        config.SetMaxCompactionRangesLoadingPerTx(1);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // Drop compaction while building enough blobs so the tablet still needs
        // compaction after reboot, once the lazily loaded map is ready.
        bool dropCompaction = true;
        bool compactionRequestObserved = false;
        TAutoPtr<IEventHandle> capturedLoadCMRequest;
        bool holdLoadCMRequest = false;

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvCompactionRequest: {
                        if (dropCompaction) {
                            return true;
                        }
                        compactionRequestObserved = true;
                        break;
                    }
                    case TEvPartitionPrivate::EvLoadCompactionMapChunkRequest: {
                        if (holdLoadCMRequest) {
                            holdLoadCMRequest = false;
                            capturedLoadCMRequest = event.Release();
                            return true;
                        }
                        break;
                    }
                }
                return false;
            });

        for (size_t i = 1; i < compactionThreshold + 1; ++i) {
            partition.WriteBlocks(i, i);
            partition.Flush();
        }

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                compactionThreshold,
                stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
        }

        dropCompaction = false;
        holdLoadCMRequest = true;

        partition.RebootTablet();

        UNIT_ASSERT(capturedLoadCMRequest);
        UNIT_ASSERT(!compactionRequestObserved);

        runtime->Send(capturedLoadCMRequest.Release());

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvPartitionPrivate::EvCompactionRequest);
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        UNIT_ASSERT(compactionRequestObserved);
    }

    Y_UNIT_TEST(ShouldNotEnqueueCompactionBeforeStateWork)
    {
        static constexpr ui32 compactionThreshold = 4;

        auto config = DefaultConfig();
        config.SetSSDMaxBlobsPerRange(compactionThreshold);
        config.SetHDDMaxBlobsPerRange(compactionThreshold);
        config.SetMaxCompactionRangesLoadingPerTx(1);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // Drop compaction while building enough blobs so the tablet still needs
        // compaction after reboot.
        bool dropCompaction = true;
        bool compactionRequestObserved = false;
        TAutoPtr<IEventHandle> capturedLoadFreshBlobsCompleted;
        bool holdLoadFreshBlobsCompleted = false;

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvCompactionRequest: {
                        if (dropCompaction) {
                            return true;
                        }
                        compactionRequestObserved = true;
                        break;
                    }
                    case TEvPartitionCommonPrivate::EvLoadFreshBlobsCompleted: {
                        if (holdLoadFreshBlobsCompleted) {
                            holdLoadFreshBlobsCompleted = false;
                            capturedLoadFreshBlobsCompleted = event.Release();
                            return true;
                        }
                        break;
                    }
                }
                return false;
            });

        for (size_t i = 1; i < compactionThreshold + 1; ++i) {
            partition.WriteBlocks(i, i);
            partition.Flush();
        }

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                compactionThreshold,
                stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
        }

        dropCompaction = false;
        holdLoadFreshBlobsCompleted = true;

        partition.RebootTablet();

        UNIT_ASSERT(capturedLoadFreshBlobsCompleted);

        // Compaction map finishes loading while the tablet is still in
        // STATE_INIT. EnqueueCompactionIfNeeded must not send a request here:
        // it would be rejected and leave compaction status stuck at Enqueued.
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
        UNIT_ASSERT(!compactionRequestObserved);

        runtime->Send(capturedLoadFreshBlobsCompleted.Release());

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvPartitionPrivate::EvCompactionRequest);
        runtime->DispatchEvents(options, TDuration::Seconds(1));

        UNIT_ASSERT(compactionRequestObserved);
    }

    Y_UNIT_TEST(ShouldAddRequestToLoadCompactionMapRangeIfNotLoaded)
    {
        const ui32 rangeCount = 100;

        auto config = DefaultConfig();
        config.SetMaxCompactionRangesLoadingPerTx(5);

        auto runtime = PrepareTestActorRuntime(config, rangeCount * 1024);

        TPartitionClient partition(*runtime);

        for (ui32 i = 0; i < rangeCount; ++i) {
            partition.WriteBlocks(TBlockRange32::WithLength(i * 1024, 256), i);
        }

        std::vector<ui32> waitOutOfOrderRangeIdx;
        TAutoPtr<IEventHandle> delayEvent;
        ui32 rangesLoaded = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvLoadCompactionMapChunkRequest: {
                        auto* msg =
                            event->Get<TEvPartitionPrivate::
                                           TEvLoadCompactionMapChunkRequest>();
                        rangesLoaded += msg->Range.Size();
                        if (!waitOutOfOrderRangeIdx.empty()) {
                            UNIT_ASSERT_EQUAL(
                                waitOutOfOrderRangeIdx.back(),
                                msg->Range.Start);
                            waitOutOfOrderRangeIdx.pop_back();
                            return false;
                        }
                        if (msg->Range.Start == 40 ||
                            msg->Range.Start == 50) {
                            UNIT_ASSERT(!delayEvent);
                            delayEvent = event.Release();
                            return true;
                        }
                        return false;
                    }
                }
                return false;
            });

        partition.RebootTablet();

        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(42 * 1024, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(66 * 1024, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(83 * 1024, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        waitOutOfOrderRangeIdx = { 80, 65 };

        UNIT_ASSERT(delayEvent);
        runtime->Send(delayEvent.Release());

        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT(waitOutOfOrderRangeIdx.empty());

        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(42 * 1024, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(66 * 1024, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }
        {
            partition.SendWriteBlocksRequest(
                TBlockRange32::WithLength(83 * 1024, 256),
                1);
            const auto response = partition.RecvWriteBlocksResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        UNIT_ASSERT(delayEvent);
        runtime->Send(delayEvent.Release());

        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_GE(rangesLoaded, rangeCount);
    }

    Y_UNIT_TEST(ShouldLoadMixedBlocksFilterByCompactionRanges)
    {
        constexpr ui32 rangeSize = 1024;
        constexpr ui32 expectedLoadRequestCount = 4;

        auto config = DefaultConfig();
        config.SetMixedBlocksFilterEnabled(true);
        config.SetMixedBlocksFilterRangesToLoadPerTx(2);

        auto runtime = PrepareTestActorRuntime(config, 5 * rangeSize);

        TPartitionClient partition(*runtime);

        TVector<std::pair<ui32, char>> writtenBlocks;
        const auto writeClient = runtime->AllocateEdgeActor();
        ui32 flushCount = 0;
        ui32 initialLoadRequestCount = 0;
        ui32 loadRequestCount = 0;
        bool initialGeneration = true;
        auto observer = runtime->AddObserver<
            TEvPartitionPrivate::TEvLoadMixedBlocksFilterChunkRequest>(
            [&](TEvPartitionPrivate::TEvLoadMixedBlocksFilterChunkRequest::TPtr&
                    event)
            {
                if (initialGeneration) {
                    ++initialLoadRequestCount;
                    return;
                }

                ++loadRequestCount;

                // The last request only discovers that all ranges have been
                // loaded. The ranges themselves are selected by its handler,
                // not carried by the scheduled event.
                if (loadRequestCount == expectedLoadRequestCount) {
                    return;
                }

                const auto range = TBlockRange32::MakeClosedIntervalWithLimit(
                    (loadRequestCount - 1) * 2,
                    loadRequestCount * 2 - 1,
                    4);

                for (ui32 rangeIndex = range.Start;
                     rangeIndex <= range.End;
                     ++rangeIndex)
                {
                    const ui32 blockIndex = rangeIndex * rangeSize + 1;
                    const char fill = rangeIndex + 1;
                    runtime->Send(new IEventHandle(
                        event->GetRecipientRewrite(),
                        writeClient,
                        partition
                            .CreateWriteBlocksRequest(blockIndex, fill)
                            .release()));
                    writtenBlocks.emplace_back(blockIndex, fill);
                }

                runtime->Send(new IEventHandle(
                    event->GetRecipientRewrite(),
                    writeClient,
                    partition.CreateFlushRequest().release()));
                ++flushCount;
            });

        partition.WaitReady();

        runtime->WaitFor(
            "mixed blocks filter load for initial tablet generation",
            [&] {
                return initialLoadRequestCount == expectedLoadRequestCount;
            });
        initialGeneration = false;

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(4 * rangeSize, 1), 2);
        partition.Flush();

        partition.RebootTablet();
        partition.WaitReady();

        runtime->WaitFor(
            "mixed blocks filter load after tablet reboot",
            [&] {
                return loadRequestCount == expectedLoadRequestCount;
            });

        UNIT_ASSERT_VALUES_EQUAL(expectedLoadRequestCount, loadRequestCount);

        for (size_t i = 0; i < writtenBlocks.size(); ++i) {
            const auto response = runtime->GrabEdgeEventRethrow<
                TEvService::TEvWriteBlocksResponse>(writeClient);
            UNIT_ASSERT(response);
            UNIT_ASSERT_C(
                SUCCEEDED(response->Get()->GetStatus()),
                response->Get()->GetErrorReason());
        }
        for (ui32 i = 0; i < flushCount; ++i) {
            const auto response = runtime->GrabEdgeEventRethrow<
                TEvPartitionPrivate::TEvFlushResponse>(writeClient);
            UNIT_ASSERT(response);
            UNIT_ASSERT_C(
                SUCCEEDED(response->Get()->GetStatus()),
                response->Get()->GetErrorReason());
        }

        for (const auto& [blockIndex, fill]: writtenBlocks) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(fill),
                GetBlockContent(partition.ReadBlocks(blockIndex)));
        }
    }

    Y_UNIT_TEST(ShouldRejectWriteIfCompactionMapIsNotLoaded1)
    {
        const ui32 rangeSize = 1024;

        auto config = DefaultConfig();
        config.SetMaxCompactionRangesLoadingPerTx(1);

        auto runtime = PrepareTestActorRuntime(config, 1024 * 1024);

        TPartitionClient partition(*runtime);

        partition.WriteBlocks(TBlockRange32::WithLength(rangeSize * 0, 10), 0);
        partition.WriteBlocks(TBlockRange32::WithLength(rangeSize * 1, 20), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(rangeSize * 2, 30), 2);
        partition.WriteBlocks(TBlockRange32::WithLength(rangeSize * 3, 40), 3);

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(100, stats.GetFreshBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
        }

        TAutoPtr<IEventHandle> loadCompactionMapEvent;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvLoadCompactionMapChunkRequest: {
                        UNIT_ASSERT(!loadCompactionMapEvent);
                        loadCompactionMapEvent = event.Release();
                        return true;
                    }
                }
                return false;
            });

        partition.RebootTablet();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(100, stats.GetFreshBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
        }

        {
            partition.SendFlushRequest();
            auto response = partition.RecvFlushResponse();
            UNIT_ASSERT(FAILED(response->GetStatus()));
        }

        UNIT_ASSERT(loadCompactionMapEvent);
        runtime->Send(loadCompactionMapEvent.Release());

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(100, stats.GetFreshBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
        }

        {
            partition.SendFlushRequest();
            auto response = partition.RecvFlushResponse();
            UNIT_ASSERT(SUCCEEDED(response->GetStatus()));
        }

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(100, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyHandleWriteBlocksErrorsWithUnconfirmedBlobs)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(
            config,
            4096,
            {},
            {.MediaKind = NCloud::NProto::STORAGE_MEDIA_HYBRID});

        TTestActorRuntimeBase::TEventFilter rejectWriteBlobFilter =
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
        {
            switch (ev->GetTypeRewrite()) {
                case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                    auto* msg =
                        ev->Get<TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                    auto& e = const_cast<NProto::TError&>(msg->Error);
                    e.SetCode(E_REJECTED);
                    return false;
                }
            };
            return false;
        };

        // Set up event order controller to ensure that
        // AddUnconfirmedBlobsResponse is processed before WriteBlobResponse
        TEventExecutionOrderFilter orderFilter(
            *runtime,
            TVector<std::pair<ui32, ui32>>{
                {TEvPartitionPrivate::EvAddUnconfirmedBlobsResponse,
                 TEvPartitionCommonPrivate::EvWriteBlobResponse}});
        runtime->SetEventFilter(orderFilter(rejectWriteBlobFilter));

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(10, 1), 1);

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            // In case of errors we just delete obsolete unconfirmed blobs
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
        }
    }

    Y_UNIT_TEST(ShouldSendCorrectBarriersInfoAfterReboot)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(
            config,
            4096,
            {},
            {.MediaKind = NCloud::NProto::STORAGE_MEDIA_HYBRID});

        using TBarrierKey = std::tuple<ui32, ui32, ui32>;
        using TBarrierValue = std::pair<ui32, ui32>;
        using TBarriers = std::map<TBarrierKey, TBarrierValue>;
        TBarriers barriers;

        bool rejectWrite = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                switch (ev->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                        if (rejectWrite) {
                            auto* msg = ev->Get<
                                TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                            auto& e = const_cast<NProto::TError&>(msg->Error);
                            e.SetCode(E_REJECTED);
                        }
                        return false;
                    }
                    case TEvBlobStorage::EvCollectGarbage: {
                        auto* msg =
                            ev->Get<TEvBlobStorage::TEvCollectGarbage>();
                        TBarrierKey key = std::tie(
                            msg->RecordGeneration,
                            msg->PerGenerationCounter,
                            msg->Channel);
                        TBarrierValue value = std::make_pair(
                            msg->CollectGeneration,
                            msg->CollectStep);
                        const auto it = barriers.insert(TBarriers::value_type(key, value));
                        UNIT_ASSERT(it.second || it.first->second == value);
                        return false;
                    }
                };
                return false;
            });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(11, 1), 0);
        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(10, 1), 1);
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
        }

        rejectWrite = true;
        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(11, 1), 0);
        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(10, 1), 1);
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
        }

        rejectWrite = false;

        partition.RebootTablet();
        partition.WaitReady();

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
        }

        UNIT_ASSERT(!barriers.empty());
    }

    Y_UNIT_TEST(ShouldCleanupUnconfirmedBlobsAfterErrorOnWriteBlob)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);
        auto runtime = PrepareTestActorRuntime(
            config,
            4096,
            {},
            {.MediaKind = NCloud::NProto::STORAGE_MEDIA_HYBRID});

        bool shouldRejectDeleteUnconfirmedBlobsRequest = true;
        // Create event filter for WriteBlobResponse rejection
        TTestActorRuntimeBase::TEventFilter rejectionFilter =
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
        {
            switch (ev->GetTypeRewrite()) {
                case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                    auto* msg =
                        ev->Get<TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                    auto& e = const_cast<NProto::TError&>(msg->Error);
                    e.SetCode(E_REJECTED);
                    return false;
                }
                case TEvPartitionPrivate::
                    EvDeleteUnconfirmedBlobsRequest: {
                    return shouldRejectDeleteUnconfirmedBlobsRequest;
                }
            };
            return false;
        };

        // Set up event order filter to ensure that
        // AddUnconfirmedBlobsResponse is processed before WriteBlobResponse
        TEventExecutionOrderFilter addWriteBlobOrderFilter(
            *runtime,
            TVector<std::pair<ui32, ui32>>{
                {TEvPartitionPrivate::EvAddUnconfirmedBlobsResponse,
                 TEvPartitionCommonPrivate::EvWriteBlobResponse}});
        runtime->SetEventFilter(addWriteBlobOrderFilter(rejectionFilter));

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(10, 1), 1);

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetUnconfirmedBlobCount());
        }

        // Set up event order filter to ensure that
        // WriteBlobResponse is processed before AddUnconfirmedBlobsResponse
        TEventExecutionOrderFilter writeAddBlobOrderFilter(
            *runtime,
            TVector<std::pair<ui32, ui32>>{
                {TEvPartitionCommonPrivate::EvWriteBlobResponse,
                 TEvPartitionPrivate::EvAddUnconfirmedBlobsResponse}});
        runtime->SetEventFilter(writeAddBlobOrderFilter(rejectionFilter));

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(11, 1), 1);

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetUnconfirmedBlobCount());
        }

        partition.RebootTablet();
        partition.WaitReady();

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
        }

        shouldRejectDeleteUnconfirmedBlobsRequest = false;

        partition.SendWriteBlocksRequest(TBlockRange32::WithLength(12, 1), 1);

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
        }
    }

    Y_UNIT_TEST(ShouldDropAllCommitBlobsWhenUnrecoverableBlobExists)
    {
        auto config = DefaultConfig();

        config.SetWriteBlobThreshold(1);
        config.SetAddingUnconfirmedBlobsEnabled(true);

        // Set MaxBlocksInBlob to 1 so writing 2 blocks will create 2 blobs
        TTestPartitionInfo partitionInfo;
        partitionInfo.MediaKind = NCloud::NProto::STORAGE_MEDIA_HYBRID;
        partitionInfo.MaxBlocksInBlob = 1;

        auto runtime = PrepareTestActorRuntime(config, 4096, {}, partitionInfo);

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                switch (ev->GetTypeRewrite()) {
                    case TEvPartitionPrivate::EvAddConfirmedBlobsRequest: {
                        return true;
                    }
                }
                return false;
            });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(2, 2), 2);
        partition.WriteBlocks(TBlockRange32::WithLength(4, 2), 2);
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(4, stats.GetConfirmedBlobCount());
        }

        bool tabletActivated = false;
        ui32 filterCallCount = 0;

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                switch (ev->GetTypeRewrite()) {
                    case NKikimr::TEvLocal::EvTabletMetrics: {
                        tabletActivated = true;
                        return false;
                    }
                    case TEvBlobStorage::EvGetResult: {
                        auto* msg = ev->Get<TEvBlobStorage::TEvGetResult>();
                        auto* mutableMsg =
                            const_cast<TEvBlobStorage::TEvGetResult*>(msg);

                        if (tabletActivated) {
                            if (filterCallCount == 0) {
                                mutableMsg->Responses[0].Status =
                                    NKikimrProto::NODATA;
                            } else if (filterCallCount == 2) {
                                mutableMsg->Responses[0].Status =
                                    NKikimrProto::ERROR;
                            }
                            ++filterCallCount;
                        }
                        return false;
                    }
                }
                return false;
            });

        partition.RebootTablet();
        partition.WaitReady();

        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUnconfirmedBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetConfirmedBlobCount());
        }
    }

    Y_UNIT_TEST(ShouldSendPartitionStatistics)
    {
        auto config = DefaultConfig();
        config.SetUsePullSchemeForVolumeStatistics(true);

        auto runtime = PrepareTestActorRuntime(config);

        bool partitionStatisticsSent = false;

        auto _ = runtime->AddObserver<
            TEvPartitionCommonPrivate::TEvGetPartCountersResponse>(
            [&](TEvPartitionCommonPrivate::TEvGetPartCountersResponse::TPtr& ev)
            {
                Y_UNUSED(ev);
                partitionStatisticsSent = true;
            });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.SendToPipe(
            std::make_unique<
                TEvPartitionCommonPrivate::TEvGetPartCountersRequest>());

        runtime->AdvanceCurrentTime(TDuration::Seconds(1));
        runtime->DispatchEvents();

        // Check that partition sent statistics
        UNIT_ASSERT(partitionStatisticsSent);
    }

    Y_UNIT_TEST(ShouldPassTraceIdToBlobstorage)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto writeReq = partition.CreateWriteBlocksRequest(0, 1);
        writeReq->CallContext->RequestId = 12345;

        auto shuttle = MakeIntrusive<TMockShuttle>(ui64{10}, ui64{10});
        writeReq->CallContext->LWOrbit.AddShuttle(shuttle);

        ui64 spanId = 0;
        writeReq->CallContext->LWOrbit.ForEachShuttle(
            [&](const NLWTrace::IShuttle* s) { spanId = s->GetSpanId(); });

        std::optional<NWilson::TTraceId> traceId;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                    traceId = NWilson::TTraceId(event->TraceId);
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.SendToPipe(std::move(writeReq));

        auto response =
            partition.RecvResponse<TEvService::TEvWriteBlocksResponse>();
        UNIT_ASSERT_C(
            SUCCEEDED(response->GetStatus()),
            response->GetErrorReason());

        NProto::TVolumeStats stats =
            partition.StatPartition()->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);

        UNIT_ASSERT(traceId.has_value());

        NWilson::TTraceId expectedTraceId(
            {12345, 0},
            spanId,
            NWilson::TTraceId::MAX_VERBOSITY,
            NWilson::TTraceId::MAX_TIME_TO_LIVE);

        UNIT_ASSERT_VALUES_EQUAL(
            expectedTraceId.GetHexTraceId(),
            traceId->GetHexTraceId());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedTraceId.GetVerbosity(),
            traceId->GetVerbosity());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedTraceId.GetTimeToLive(),
            traceId->GetTimeToLive());
    }

    Y_UNIT_TEST(ShouldZeroFreshBlocks)
    {
        auto config = DefaultConfig();

        config.SetFreshChannelWriteRequestsEnabled(true);
        config.SetFreshChannelZeroRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();


        auto checkFreshBlocksCount = [&](ui32 expectedCount)
        {
            auto partitionInfo = partition.GetPartitionInfo();
            auto value =
                NJson::ReadJsonFastTree(partitionInfo->Record.GetPayload());
            auto stateJson = value["State"];
            UNIT_ASSERT_VALUES_EQUAL(
                expectedCount,
                stateJson["FreshBlocksFromChannel"].GetInteger());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stateJson["FreshBlocksFromDb"].GetInteger());
        };

        partition.WriteBlocks(2, 2);

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(partition.ReadBlocks(2)));

        checkFreshBlocksCount(1);

        partition.ZeroBlocks(2);

        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlockContent(partition.ReadBlocks(2)));

        checkFreshBlocksCount(1);

        partition.RebootTablet();
        partition.WaitReady();

        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlockContent(partition.ReadBlocks(2)));

        // 0 blocks because of flush
        checkFreshBlocksCount(0);
    }

    Y_UNIT_TEST(ShouldRejectSmallZerosAfterReachingFreshByteCountHardLimit)
    {
        NProto::TStorageServiceConfig config;
        config.SetFreshByteCountHardLimitHDD(8_KB);
        config.SetFlushThresholdHDD(4_MB);
        config.SetFreshChannelWriteRequestsEnabled(true);
        config.SetFreshChannelZeroRequestsEnabled(true);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);
        partition.WriteBlocks(TBlockRange32::MakeOneBlock(0), 1);

        partition.SendZeroBlocksRequest(0);
        auto response = partition.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(
            HasProtoFlag(response->GetError().GetFlags(), NProto::EF_SILENT));

        partition.Flush();

        partition.SendZeroBlocksRequest(0);
        response = partition.RecvZeroBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldNotLoseAnyBlocksWhileWaitingForCheckpointCreation)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        bool intercept = false;
        std::unique_ptr<IEventHandle> putEvent;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvPut
                        && intercept)
                {
                    putEvent.reset(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.WriteBlocks(0, '1');
        intercept = true;

        partition.SendWriteBlocksRequest(1, '2');

        runtime->DispatchEvents({}, 10ms);

        UNIT_ASSERT(putEvent);
        intercept = false;

        partition.SendCreateCheckpointRequest("c1");

        runtime->DispatchEvents({}, 10ms);

        partition.WriteBlocks(0, '3');

        runtime->SendAsync(putEvent.release());

        partition.RecvWriteBlocksResponse();
        partition.RecvCreateCheckpointResponse();

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('1') + GetBlockContent('2'),
            GetBlocksContent(
                partition.ReadBlocks(TBlockRange32::WithLength(0, 2), "c1")));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('3') + GetBlockContent('2'),
            GetBlocksContent(
                partition.ReadBlocks(TBlockRange32::WithLength(0, 2))));

        partition.Flush();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBlobsCount());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('1') + GetBlockContent('2'),
            GetBlocksContent(
                partition.ReadBlocks(TBlockRange32::WithLength(0, 2), "c1")));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('3') + GetBlockContent('2'),
            GetBlocksContent(
                partition.ReadBlocks(TBlockRange32::WithLength(0, 2))));

        partition.DeleteCheckpoint("c1");

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('3') + GetBlockContent('2'),
            GetBlocksContent(
                partition.ReadBlocks(TBlockRange32::WithLength(0, 2))));
    }

    void DoTestShouldCleanupMergedBlobsWithoutReadingBlockMasks(
        ui32 blockSize = DefaultBlockSize)
    {
        constexpr ui32 MaxBlobSize = 4_MB;
        const ui32 maxBlocksInBlob =
            CalculateMaxBlocksInBlob(MaxBlobSize, blockSize);
        const ui32 halfMaxBlocksInBlob = maxBlocksInBlob / 2;

        auto config = DefaultConfig();
        config.SetReadBlockMaskOnCompactionOptimizationEnabled(true);

        TTestPartitionInfo partitionInfo;
        if (blockSize != DefaultBlockSize) {
            partitionInfo.BlockSize = blockSize;
        }
        if (maxBlocksInBlob != MaxBlocksCount) {
            partitionInfo.MaxBlocksInBlob = maxBlocksInBlob;
        }

        auto runtime = PrepareTestActorRuntime(
            config,
            2 * maxBlocksInBlob,
            {},
            partitionInfo);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
        }

        WriteBlocksWithBlockSize(
            partition,
            TBlockRange32::WithLength(0, maxBlocksInBlob),
            '1',
            blockSize);

        WriteBlocksWithBlockSize(
            partition,
            TBlockRange32::WithLength(0, maxBlocksInBlob),
            '2',
            blockSize);

        WriteBlocksWithBlockSize(
            partition,
            TBlockRange32::WithLength(maxBlocksInBlob, maxBlocksInBlob),
            '3',
            blockSize);

        WriteBlocksWithBlockSize(
            partition,
            TBlockRange32::WithLength(halfMaxBlocksInBlob, maxBlocksInBlob),
            '4',
            blockSize);

        //  Expected Merged blobs:
        //
        //    4 4
        //      3 3
        //  2 2
        //  1 1

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(4, stats.GetMergedBlobsCount());
        }

        partition.Compaction();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(5, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                3,
                stats.GetBlobsProcessedDuringCompaction());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetBlockMaskReadDuringCompaction());
        }

        partition.Cleanup();

        //  Expected Merged blobs:
        //
        //  2 4
        //    4 4
        //      3 3

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('2', halfMaxBlocksInBlob, blockSize) +
                GetBlocksContent('4', halfMaxBlocksInBlob, blockSize),
            GetBlocksContent(partition.ReadBlocks(
                TBlockRange32::WithLength(0, maxBlocksInBlob))));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('4', halfMaxBlocksInBlob, blockSize) +
                GetBlocksContent('3', halfMaxBlocksInBlob, blockSize),
            GetBlocksContent(partition.ReadBlocks(
                TBlockRange32::WithLength(maxBlocksInBlob, maxBlocksInBlob))));

        // Blobs from Second Compaction range should stay
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMergedBlobsCount());
        }

        partition.Compaction();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(4, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                5,
                stats.GetBlobsProcessedDuringCompaction());
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                stats.GetBlockMaskReadDuringCompaction());
        }

        partition.Cleanup();

        //  Expected Merged blobs:
        //
        //      4 3
        //  2 4

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('2', halfMaxBlocksInBlob, blockSize) +
                GetBlocksContent('4', halfMaxBlocksInBlob, blockSize),
            GetBlocksContent(partition.ReadBlocks(
                TBlockRange32::WithLength(0, maxBlocksInBlob))));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('4', halfMaxBlocksInBlob, blockSize) +
                GetBlocksContent('3', halfMaxBlocksInBlob, blockSize),
            GetBlocksContent(partition.ReadBlocks(
                TBlockRange32::WithLength(maxBlocksInBlob, maxBlocksInBlob))));

        // Blobs from Second Compaction range compacted
        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldCleanupMergedBlobsWithoutReadingBlockMasks)
    {
        DoTestShouldCleanupMergedBlobsWithoutReadingBlockMasks();
    }

    Y_UNIT_TEST(
        ShouldCleanupMergedBlobsWithoutReadingBlockMasksForNonDefaultBlockSize)
    {
        DoTestShouldCleanupMergedBlobsWithoutReadingBlockMasks(32_KB);
    }

    Y_UNIT_TEST(
        ShouldNotLoseAnyMixedMergedBlocksWhileWaitingForCheckpointCreation)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0, '1');
        partition.Flush();

        bool interceptTransactions = true;

        std::unique_ptr<IEventHandle> executeTransactionsEvent;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvExecuteTransactions &&
                    interceptTransactions)
                {
                    executeTransactionsEvent.reset(event.Release());
                    interceptTransactions = false;

                    return true;
                }
                return false;
            });

        partition.SendCreateCheckpointRequest("c1");
        partition.Compaction();
        partition.Cleanup();

        UNIT_ASSERT(executeTransactionsEvent);

        partition.SendReadBlocksRequest(0, "c1");
        auto readBlocksResponse = partition.RecvReadBlocksResponse();

        // Check that create checkpoint transaction is not executed
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, readBlocksResponse->GetStatus());

        runtime->SendAsync(executeTransactionsEvent.release());

        partition.RecvCreateCheckpointResponse();

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('1'),
            GetBlockContent(partition.ReadBlocks(0, "c1")));
    }

    Y_UNIT_TEST(ShouldCleanupMixedBlobsWithoutReadingBlockMasks)
    {
        auto config = DefaultConfig();
        config.SetReadBlockMaskOnCompactionOptimizationEnabled(true);

        auto runtime = PrepareTestActorRuntime(config, 2048);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
        }

        for (size_t i = 1019; i < 1024; ++i) {
            partition.WriteBlocks(i, 'a' + i - 1019);
        }

        partition.Flush();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMergedBlobsCount());
        }

        partition.Compaction();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetBlobsProcessedDuringCompaction());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats.GetBlockMaskReadDuringCompaction());
        }

        partition.Cleanup();

        for (size_t i = 1019; i < 1024; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('a' + i - 1019),
                GetBlockContent(partition.ReadBlocks(i)));
        }

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }

        for (size_t i = 1019; i < 1030; ++i) {
            partition.WriteBlocks(i, 'b' + i - 1019);
        }

        partition.Flush();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMergedBlobsCount());
        }

        partition.Compaction();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                3,
                stats.GetBlobsProcessedDuringCompaction());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetBlockMaskReadDuringCompaction());
        }

        partition.Cleanup();

        for (size_t i = 1019; i < 1030; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('b' + i - 1019),
                GetBlockContent(partition.ReadBlocks(i)));
        }

        partition.Compaction();

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(
                4,
                stats.GetBlobsProcessedDuringCompaction());
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                stats.GetBlockMaskReadDuringCompaction());
        }

        partition.Cleanup();

        for (size_t i = 1019; i < 1030; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('b' + i - 1019),
                GetBlockContent(partition.ReadBlocks(i)));
        }

        {
            auto response = partition.StatPartition();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMergedBlobsCount());
        }
    }

    Y_UNIT_TEST(ShouldReadBlobInfo)
    {
        constexpr ui32 rangeSize = 1024;
        constexpr ui32 blockCount = rangeSize * 3;

        auto config = DefaultConfig();

        auto runtime = PrepareTestActorRuntime(config, blockCount);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        TVector<TBlockRange32> blockRanges = {
            TBlockRange32::WithLength(0, rangeSize),
            TBlockRange32::WithLength(rangeSize / 2, rangeSize),
            TBlockRange32::WithLength(rangeSize, rangeSize),
        };

        TVector<TPartialBlobId> blobs;
        bool interceptWriteBlobRequest = true;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobRequest: {
                        if (interceptWriteBlobRequest) {
                            auto* msg = event->Get<TEvPartitionCommonPrivate::
                                                       TEvWriteBlobRequest>();
                            blobs.push_back(msg->BlobId);
                        }
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        char fill = '1';
        for (const auto& blockRange: blockRanges) {
            partition.WriteBlocks(blockRange, fill);
            fill++;
        }

        interceptWriteBlobRequest = false;

        TBlockMask emptyBlockMask;

        TBlockMask fullBlockMask;
        fullBlockMask.Set(0, MaxBlocksCount);

        TBlockMask halfBlockMask;
        halfBlockMask.Set(0, MaxBlocksCount / 2);

        {
            auto blobsInfo = partition.CompactionReadBlobInfo(blobs, blobs);

            UNIT_ASSERT_VALUES_EQUAL(
                blobsInfo->BlobMetasForBlobs.size(),
                3);
            for (size_t i = 0; i < blockRanges.size(); ++i) {
                const auto& blobMeta = blobsInfo->BlobMetasForBlobs[i];
                UNIT_ASSERT(blobMeta.HasMergedBlocks());
                UNIT_ASSERT_VALUES_EQUAL(
                    blockRanges[i].Start,
                    blobMeta.GetMergedBlocks().GetStart());
                UNIT_ASSERT_VALUES_EQUAL(
                    blockRanges[i].End,
                    blobMeta.GetMergedBlocks().GetEnd());
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    blobMeta.GetMergedBlocks().GetSkipped());
            }

            UNIT_ASSERT_VALUES_EQUAL(
                blobsInfo->BlockMasksForBlobs.size(),
                3);
            for (size_t i = 0; i < blockRanges.size(); ++i) {
                UNIT_ASSERT_C(
                    emptyBlockMask == blobsInfo->BlockMasksForBlobs[i],
                    TStringBuilder()
                        << BlockMaskAsString(emptyBlockMask) << " != "
                        << BlockMaskAsString(blobsInfo->BlockMasksForBlobs[i]));
            }
        }

        partition.Compaction();

        {
            auto blobsInfo = partition.CompactionReadBlobInfo(blobs, blobs);

            UNIT_ASSERT_VALUES_EQUAL(
                blobsInfo->BlockMasksForBlobs.size(),
                3);
            TVector<TBlockMask> expectedBlockMasks = {
                fullBlockMask,
                halfBlockMask,
                emptyBlockMask};
            for (size_t i = 0; i < blockRanges.size(); ++i) {
                UNIT_ASSERT_C(
                    expectedBlockMasks[i] == blobsInfo->BlockMasksForBlobs[i],
                    TStringBuilder()
                        << BlockMaskAsString(expectedBlockMasks[i]) << " != "
                        << BlockMaskAsString(blobsInfo->BlockMasksForBlobs[i]));
            }
        }

        partition.Compaction();

        {
            auto blobsInfo = partition.CompactionReadBlobInfo(blobs, blobs);

            UNIT_ASSERT_VALUES_EQUAL(blobsInfo->BlockMasksForBlobs.size(), 3);
            TVector<TBlockMask> expectedBlockMasks = {
                fullBlockMask,
                fullBlockMask,
                fullBlockMask};
            for (size_t i = 0; i < blockRanges.size(); ++i) {
                UNIT_ASSERT_C(
                    expectedBlockMasks[i] == blobsInfo->BlockMasksForBlobs[i],
                    TStringBuilder()
                        << BlockMaskAsString(expectedBlockMasks[i]) << " != "
                        << BlockMaskAsString(blobsInfo->BlockMasksForBlobs[i]));
            }
        }
    }

    Y_UNIT_TEST(ShouldKeepBaseDiskPipeAliveWhenEnabled)
    {
        auto config = DefaultConfig();
        config.SetBaseDiskPipeKeepAliveEnabled(true);

        const auto keepAliveInterval = TDuration::Seconds(2);
        config.SetVolumeProxyPipeInactivityTimeout(
            keepAliveInterval.MilliSeconds() * 2);

        auto setup = SetupOverlayPartition(
            TestTabletId,
            TestTabletId2,
            {},   // basePartitionContent
            {},   // channelsCount
            DefaultBlockSize,
            1024,
            config);
        auto& runtime = *setup.Runtime;

        ui64 pingCount = 0;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() == TEvVolumeProxy::EvKeepAliveRequest) {
                    ++pingCount;
                }
                return false;
            });

        // Drive simulated time across several intervals; the keep-alive actor
        // must keep pinging the base-disk volume periodically.
        for (ui32 i = 0; i < 3; ++i) {
            runtime.AdvanceCurrentTime(keepAliveInterval);
            runtime.DispatchEvents({}, TDuration::MilliSeconds(50));
        }

        UNIT_ASSERT_GE(pingCount, 2u);
    }

    Y_UNIT_TEST(ShouldNotKeepBaseDiskPipeAliveWhenDisabled)
    {
        auto config = DefaultConfig();
        config.SetBaseDiskPipeKeepAliveEnabled(false);

        const auto pipeInactivityInterval = TDuration::Seconds(5);
        config.SetVolumeProxyPipeInactivityTimeout(
            pipeInactivityInterval.MilliSeconds());

        auto setup = SetupOverlayPartition(
            TestTabletId,
            TestTabletId2,
            {},
            {},
            DefaultBlockSize,
            1024,
            config);
        auto& runtime = *setup.Runtime;

        ui64 pingCount = 0;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() == TEvVolumeProxy::EvKeepAliveRequest) {
                    ++pingCount;
                }
                return false;
            });

        runtime.AdvanceCurrentTime(
            pipeInactivityInterval + TDuration::Seconds(1));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(50));

        UNIT_ASSERT_VALUES_EQUAL(0u, pingCount);
    }

    Y_UNIT_TEST(ShouldNotReturnBlobIdForFreshBlocksInDescribeWhenIndexOnlyIsOff)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::MakeOneBlock(0);
        partition.WriteBlocks(range, char(1));

        NKikimr::TLogoBlobID blobIdFromContent;
        {
            const auto response = partition.DescribeBlocks(range);
            UNIT_ASSERT_VALUES_EQUAL(1, response->Record.FreshBlockRangesSize());
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.BlobPiecesSize());
            const auto& fr = response->Record.GetFreshBlockRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(char(1)), fr.GetBlocksContent());
            blobIdFromContent = LogoBlobIDFromLogoBlobID(fr.GetBlobId());
            UNIT_ASSERT_VALUES_EQUAL(false, blobIdFromContent.IsValid());
        }
    }

    Y_UNIT_TEST(ShouldNotDescribeZeroedBlocksFromFreshChannel)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);
        config.SetFreshChannelZeroRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto writeRange = TBlockRange32::WithLength(1, 4);
        const auto zeroRange = TBlockRange32::WithLength(2, 2);
        partition.WriteBlocks(writeRange, char(1));
        partition.ZeroBlocks(zeroRange);

        runtime->SetEventFilter(
            [](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                return event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvFlushRequest;
            });
        partition.RebootTablet();
        partition.WaitReady();

        const auto response = partition.DescribeBlocks(writeRange);
        const auto& record = response->Record;

        UNIT_ASSERT_VALUES_EQUAL(2, record.FreshBlockRangesSize());
        UNIT_ASSERT_VALUES_EQUAL(0, record.BlobPiecesSize());

        UNIT_ASSERT_VALUES_EQUAL(
            writeRange.Start,
            record.GetFreshBlockRanges(0).GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(
            writeRange.End,
            record.GetFreshBlockRanges(1).GetStartIndex());
        for (const auto& range: record.GetFreshBlockRanges()) {
            UNIT_ASSERT_VALUES_EQUAL(1, range.GetBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent(char(1)),
                range.GetBlocksContent());
            UNIT_ASSERT(!zeroRange.Contains(range.GetStartIndex()));
        }
    }

    Y_UNIT_TEST(ShouldReturnBlobIdForFreshBlocksInDescribeWhenIndexOnlyIsTrue)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const ui32 channelCount = DataChannelOffset + 2;
        const ui32 freshChannelNo = channelCount - 1;

        NKikimr::TLogoBlobID blobIdFromContent;
        runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobRequest: {
                        auto* msg = event->Get<TEvPartitionCommonPrivate::TEvWriteBlobRequest>();
                        if (msg->BlobId.Channel() != freshChannelNo) {
                            break;
                        }

                        blobIdFromContent = NKikimr::TLogoBlobID(
                            TestTabletId,
                            msg->BlobId.Generation(),
                            msg->BlobId.Step(),
                            msg->BlobId.Channel(),
                            msg->BlobId.BlobSize(),
                            msg->BlobId.Cookie());
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        const auto range = TBlockRange32::MakeOneBlock(0);
        partition.WriteBlocks(range, char(1));

        auto request = partition.CreateDescribeBlocksRequest(range);
        request->Record.SetIndexOnly(true);
        partition.SendToPipe(std::move(request));
        const auto response =
            partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.FreshBlockRangesSize());
        const auto& fr = response->Record.GetFreshBlockRanges(0);
        UNIT_ASSERT(fr.GetBlocksContent().empty());
        UNIT_ASSERT(LogoBlobIDFromLogoBlobID(fr.GetBlobId()).IsValid());
        UNIT_ASSERT_VALUES_EQUAL(
            blobIdFromContent,
            LogoBlobIDFromLogoBlobID(fr.GetBlobId()));
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlobRequestForFreshBlob)
    {
        auto config = DefaultConfig();
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::MakeOneBlock(0);
        partition.WriteBlocks(range, char(1));

        auto request = partition.CreateDescribeBlocksRequest(range);
        request->Record.SetIndexOnly(true);
        partition.SendToPipe(std::move(request));
        const auto describeResponse =
            partition.RecvResponse<TEvVolume::TEvDescribeBlocksResponse>();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, describeResponse->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(1, describeResponse->Record.FreshBlockRangesSize());

        const auto freshBlobId = LogoBlobIDFromLogoBlobID(
            describeResponse->Record.GetFreshBlockRanges(0).GetBlobId());
        UNIT_ASSERT(freshBlobId.IsValid());

        const auto response = partition.DescribeBlob(freshBlobId);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.BlocksSize());
        UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetBlocks(0).GetBlockIndex());
    }

    Y_UNIT_TEST(ShouldHandleDescribeBlobRequestForMergedBlob)
    {
        auto runtime = PrepareTestActorRuntime();
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(11, 4);
        partition.WriteBlocks(range, char(1));
        partition.Flush();

        const auto describeBlocks = partition.DescribeBlocks(range);
        UNIT_ASSERT_VALUES_EQUAL(1, describeBlocks->Record.BlobPiecesSize());

        const auto blobId = LogoBlobIDFromLogoBlobID(
            describeBlocks->Record.GetBlobPieces(0).GetBlobId());
        UNIT_ASSERT(blobId.IsValid());

        const auto response = partition.DescribeBlob(blobId);
        UNIT_ASSERT_VALUES_EQUAL(range.Size(), response->Record.BlocksSize());

        for (ui32 i = 0; i < range.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                range.Start + i,
                response->Record.GetBlocks(i).GetBlockIndex());
            UNIT_ASSERT_VALUES_EQUAL(i, response->Record.GetBlocks(i).GetBlobOffset());
        }
    }

    Y_UNIT_TEST(ShouldReportMixedBlocksFilterMetrics)
    {
        auto config = DefaultConfig();
        config.SetMixedBlocksFilterEnabled(true);
        config.SetMixedBlocksFilterRangesToLoadPerTx(1);

        auto runtime = PrepareTestActorRuntime(config);

        ui64 falsePositives = 0;
        ui64 truePositives = 0;
        ui64 memorySize = 0;

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvStatsService::EvVolumePartCounters)
                {
                    const auto* msg =
                        event->Get<TEvStatsService::TEvVolumePartCounters>();
                    falsePositives +=
                        msg->DiskCounters->Cumulative
                            .MixedBlocksFilterFalsePositives.Value;
                    truePositives += msg->DiskCounters->Cumulative
                                         .MixedBlocksFilterTruePositives.Value;
                    memorySize = msg->DiskCounters->Simple
                                     .MixedBlocksFilterMemSize.Value;
                }
                return false;
            });

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // Initialize the filter's first compaction range.
        partition.WriteBlocks(0, 1);
        partition.Flush();
        partition.Compaction();

        partition.CreateCheckpoint("checkpoint");

        // This mixed block is newer than the checkpoint. The current read is
        // a true positive; the checkpoint read is a false positive because
        // the filter only knows that the range may contain mixed blocks.
        partition.WriteBlocks(1, 2);
        partition.Flush();

        // Reload the filter from the mixed index.
        partition.RebootTablet();
        partition.WaitReady();
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(1) + GetBlockContent(2),
            GetBlocksContent(
                partition.ReadBlocks(TBlockRange32::WithLength(0, 2))));
        UNIT_ASSERT_VALUES_EQUAL(
            TString(),
            GetBlockContent(partition.ReadBlocks(1, "checkpoint")));

        partition.SendToPipe(
            std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvStatsService::EvVolumePartCounters);
            runtime->DispatchEvents(options);
        }

        UNIT_ASSERT_VALUES_EQUAL(1, falsePositives);
        UNIT_ASSERT_VALUES_EQUAL(1, truePositives);
        UNIT_ASSERT(memorySize > 0);
    }

    Y_UNIT_TEST(ShouldFillStoredBytesCountToDiskSizeRatioCounter)
    {
        auto config = DefaultConfig();
        config.SetSSDMaxBlobsPerRange(Max<ui32>());
        config.SetHDDMaxBlobsPerRange(Max<ui32>());
        config.SetCompactionGarbageThreshold(Max<ui32>());
        config.SetCompactionRangeGarbageThreshold(Max<ui32>());

        auto runtime = PrepareTestActorRuntime(config);

        ui64 storedBytesCountToDiskSizeRatio = false;

        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvStatsService::EvVolumePartCounters: {
                        auto* msg =
                            event
                                ->Get<TEvStatsService::TEvVolumePartCounters>();
                        const auto& sc = msg->DiskCounters->Simple;
                        storedBytesCountToDiskSizeRatio =
                            sc.StoredBytesCountToDiskSizeRatio.Value;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), '0');

        auto updateCounters = [&]()
        {
            partition.SendToPipe(
                std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
            {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(
                    TEvStatsService::EvVolumePartCounters);
                runtime->DispatchEvents(options);
            }
        };

        updateCounters();

        UNIT_ASSERT_VALUES_EQUAL(100, storedBytesCountToDiskSizeRatio);

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), '1');
        updateCounters();
        UNIT_ASSERT_VALUES_EQUAL(200, storedBytesCountToDiskSizeRatio);

        partition.WriteBlocks(TBlockRange32::WithLength(0, 512), '2');
        updateCounters();
        UNIT_ASSERT_VALUES_EQUAL(250, storedBytesCountToDiskSizeRatio);

        partition.WriteBlocks(TBlockRange32::WithLength(0, 256), '3');
        updateCounters();
        UNIT_ASSERT_VALUES_EQUAL(275, storedBytesCountToDiskSizeRatio);

        partition.Compaction();
        partition.Cleanup();

        updateCounters();
        UNIT_ASSERT_VALUES_EQUAL(100, storedBytesCountToDiskSizeRatio);
    }

    Y_UNIT_TEST(ShouldDrainWhenFreshByteCountHardLimitExceeded)
    {
        auto config = DefaultConfig();
        config.SetFreshByteCountHardLimitHDD(8_KB);
        config.SetFreshChannelWriteRequestsEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(0, 1);
        partition.WriteBlocks(0, 1);

        partition.SendWriteBlocksRequest(0, 1);
        auto response = partition.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(
            HasProtoFlag(response->GetError().GetFlags(), NProto::EF_SILENT));

        partition.Drain();
    }

    Y_UNIT_TEST(ShouldAccountForConcurrentWritesInCompactionMapCounters)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);   // disable FreshBlocks
        config.SetHDDMaxBlobsPerRange(999);
        config.SetSSDMaxBlobsPerRange(999);
        config.SetSplitCompactionTxEnabled(true);
        config.SetCompactionStatsTrackerEnabled(true);

        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(1, 1);
        partition.WriteBlocks(2, 2);
        partition.WriteBlocks(3, 3);

        bool interceptCompactionAddBlobs = true;
        TAutoPtr<IEventHandle> compactionAddBlobsRequest;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvAddBlobsRequest)
                {
                    const auto* msg =
                        event->Get<TEvPartitionPrivate::TEvAddBlobsRequest>();
                    if (msg->Mode == ADD_COMPACTION_RESULT &&
                        interceptCompactionAddBlobs)
                    {
                        interceptCompactionAddBlobs = false;
                        compactionAddBlobsRequest = event.Release();
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.SendCompactionRequest();
        runtime->DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));

        UNIT_ASSERT(compactionAddBlobsRequest);

        partition.WriteBlocks(1, 11);

        runtime->Send(compactionAddBlobsRequest.Release());

        auto compactionResponse = partition.RecvCompactionResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, compactionResponse->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(11),
            GetBlockContent(partition.ReadBlocks(1)));

        const auto counters = partition.GetCompactionCounters(0);
        UNIT_ASSERT_VALUES_EQUAL(2, counters->Counters.BlobCount);
        UNIT_ASSERT_VALUES_EQUAL(4, counters->Counters.BlockCount);
        UNIT_ASSERT_VALUES_EQUAL(3, counters->Counters.UsedBlockCount);
        UNIT_ASSERT(!counters->Counters.Compacted);
    }

    void AssertHandleClasses(
        NKikimrBlobStorage::EGetHandleClass expected,
        const TVector<NKikimrBlobStorage::EGetHandleClass>& actual)
    {
        UNIT_ASSERT(!actual.empty());
        for (const auto handleClass: actual) {
            UNIT_ASSERT_VALUES_EQUAL(
                NKikimrBlobStorage::EGetHandleClass_Name(expected),
                NKikimrBlobStorage::EGetHandleClass_Name(handleClass));
        }
    }

    NKikimrBlobStorage::EGetHandleClass GetExpectedBlobReadHandleClass(
        bool useLowPriorityBlobStorageIO)
    {
        return useLowPriorityBlobStorageIO ? NKikimrBlobStorage::LowRead
                                           : NKikimrBlobStorage::FastRead;
    }

    Y_UNIT_TEST(ShouldReadBlobsWithLowReadHandleClassWhenRequested)
    {
        auto runtime = PrepareTestActorRuntime();

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 8);
        partition.WriteBlocks(range, char(1));
        partition.Flush();

        THashSet<TLogoBlobID> readBlobIds;
        TVector<NKikimrBlobStorage::EGetHandleClass> readBlobHandleClasses;
        TVector<NKikimrBlobStorage::EGetHandleClass> vGetHandleClasses;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev)
            {
                Y_UNUSED(runtime);

                switch (ev->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvReadBlobRequest: {
                        const auto* msg = ev->Get<
                            TEvPartitionCommonPrivate::TEvReadBlobRequest>();
                        readBlobIds.insert(msg->BlobId);
                        readBlobHandleClasses.push_back(msg->HandleClass);
                        break;
                    }
                    case TEvBlobStorage::EvVGet: {
                        const auto* msg = ev->Get<TEvBlobStorage::TEvVGet>();
                        for (const auto& query: msg->Record.GetExtremeQueries())
                        {
                            const auto blobId =
                                LogoBlobIDFromLogoBlobID(query.GetId())
                                    .FullID();
                            if (readBlobIds.contains(blobId)) {
                                vGetHandleClasses.push_back(
                                    msg->Record.GetHandleClass());
                            }
                        }
                        break;
                    }
                }
                return false;
            });

        const auto checkAndResetHandleClasses =
            [&](NKikimrBlobStorage::EGetHandleClass expected)
        {
            AssertHandleClasses(expected, readBlobHandleClasses);
            AssertHandleClasses(expected, vGetHandleClasses);
            readBlobIds.clear();
            readBlobHandleClasses.clear();
            vGetHandleClasses.clear();
        };

        for (const bool useLowPriorityBlobStorageIO: {false, true}) {
            const auto expectedHandleClass =
                GetExpectedBlobReadHandleClass(useLowPriorityBlobStorageIO);

            {
                auto request = partition.CreateReadBlocksRequest(range);
                request->Record.MutableHeaders()
                    ->SetUseLowPriorityBlobStorageIO(
                        useLowPriorityBlobStorageIO);
                partition.SendToPipe(std::move(request));

                const auto response = partition.RecvReadBlocksResponse();
                UNIT_ASSERT_VALUES_EQUAL_C(
                    S_OK,
                    response->GetStatus(),
                    response->GetErrorReason());
                UNIT_ASSERT_VALUES_EQUAL(
                    GetBlocksContent(char(1), range.Size()),
                    GetBlocksContent(response));
                checkAndResetHandleClasses(expectedHandleClass);
            }

            {
                TVector<TString> blocks;
                auto sglist = ResizeBlocks(
                    blocks,
                    range.Size(),
                    TString::TUninitialized(DefaultBlockSize));
                auto request =
                    partition.CreateReadBlocksLocalRequest(range, sglist);
                request->Record.MutableHeaders()
                    ->SetUseLowPriorityBlobStorageIO(
                        useLowPriorityBlobStorageIO);
                partition.SendToPipe(std::move(request));

                const auto response = partition.RecvReadBlocksLocalResponse();
                UNIT_ASSERT_VALUES_EQUAL_C(
                    S_OK,
                    response->GetStatus(),
                    response->GetErrorReason());
                for (const auto& block: blocks) {
                    UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(char(1)), block);
                }
                checkAndResetHandleClasses(expectedHandleClass);
            }
        }
    }

    Y_UNIT_TEST(
        ShouldReadOwnAndBaseDiskBlobsWithLowReadHandleClassWhenRequested)
    {
        const TPartitionContent baseContent = {
            TBlob(1, 1, 4),   // blocks 0..3
            TBlob(2, 1, 4),   // blocks 4..7
        };

        auto partitionWithRuntime =
            SetupOverlayPartition(TestTabletId, TestTabletId2, baseContent);
        auto& partition = *partitionWithRuntime.Partition;

        // The test volume proxy describes whole base blobs regardless of the
        // requested range, so the own blocks must not cut a base blob off.
        const auto ownRange = TBlockRange32::MakeClosedInterval(3, 4);
        partition.WriteBlocks(ownRange, char(9));
        partition.Flush();

        TVector<NKikimrBlobStorage::EGetHandleClass> ownBlobHandleClasses;
        TVector<NKikimrBlobStorage::EGetHandleClass> baseDiskBlobHandleClasses;
        partitionWithRuntime.Runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev)
            {
                bool handled = false;

                const auto replyToBaseDiskGet =
                    [&](const TEvBlobStorage::TEvGet::TPtr& getEv)
                {
                    handled = EventHandler(TestTabletId2, getEv, runtime);
                };

                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvBlobStorage::TEvGet, replyToBaseDiskGet);
                    case TEvPartitionCommonPrivate::EvReadBlobRequest: {
                        const auto* msg = ev->Get<
                            TEvPartitionCommonPrivate::TEvReadBlobRequest>();
                        auto& handleClasses =
                            msg->BlobId.TabletID() == TestTabletId2
                                ? baseDiskBlobHandleClasses
                                : ownBlobHandleClasses;
                        handleClasses.push_back(msg->HandleClass);
                        break;
                    }
                }
                return handled;
            });

        const auto readRange = TBlockRange32::WithLength(0, 8);
        const auto baseDiskContent = GetBlocksContent(baseContent);
        const auto expectedContent =
            baseDiskContent.substr(0, ownRange.Start * DefaultBlockSize) +
            GetBlocksContent(char(9), ownRange.Size()) +
            baseDiskContent.substr((ownRange.End + 1) * DefaultBlockSize);

        for (const bool useLowPriorityBlobStorageIO: {false, true}) {
            const auto expectedHandleClass =
                GetExpectedBlobReadHandleClass(useLowPriorityBlobStorageIO);

            auto request = partition.CreateReadBlocksRequest(readRange);
            request->Record.MutableHeaders()->SetUseLowPriorityBlobStorageIO(
                useLowPriorityBlobStorageIO);
            partition.SendToPipe(std::move(request));

            const auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedContent,
                GetBlocksContent(response));

            AssertHandleClasses(expectedHandleClass, ownBlobHandleClasses);
            AssertHandleClasses(expectedHandleClass, baseDiskBlobHandleClasses);
            ownBlobHandleClasses.clear();
            baseDiskBlobHandleClasses.clear();
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
