#pragma once

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/events.h>
#include <cloud/blockstore/libs/storage/core/channel_permissions.h>
#include <cloud/blockstore/libs/storage/core/disk_counters.h>
#include <cloud/blockstore/libs/storage/core/metrics.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/storage/core/tablet.h>
#include <cloud/blockstore/libs/storage/partition_common/blob_compressor.h>
#include <cloud/blockstore/libs/storage/partition_common/model/blob_markers.h>
#include <cloud/blockstore/libs/storage/partition_common/model/fresh_blob.h>
#include <cloud/blockstore/libs/storage/partition_common/model/group_downtimes.h>
#include <cloud/blockstore/libs/storage/partition_common/model/resource_metrics_updates_queue.h>
#include <cloud/blockstore/libs/storage/partition_common/part_counters_wrapper.h>
#include <cloud/blockstore/libs/storage/partition_common/part_thread_safe_state.h>
#include <cloud/blockstore/libs/storage/protos/part.pb.h>
#include <cloud/blockstore/libs/storage/protos_ydb/volume.pb.h>

#include <cloud/storage/core/libs/tablet/model/partial_blob_id.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/base/logoblob.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

#define BLOCKSTORE_PARTITION_COMMON_REQUESTS_PRIVATE(xxx, ...)                 \
    xxx(ReadBlob,                  __VA_ARGS__)                                \
    xxx(TrimFreshLog,              __VA_ARGS__)                                \
    xxx(WriteBlob,                 __VA_ARGS__)                                \
    xxx(PatchBlob,                 __VA_ARGS__)                                \
    xxx(GetFreshChannelsInfo,      __VA_ARGS__)                                \
    xxx(AddFreshBlocks,            __VA_ARGS__)                                \
// BLOCKSTORE_PARTITION_COMMON_REQUESTS_PRIVATE

////////////////////////////////////////////////////////////////////////////////

enum class EErrorSource
{
    Regular,
    ContractViolation,
    BlobStorage,
};

enum class EBlobIOOrigin
{
    User,
    System,
};

////////////////////////////////////////////////////////////////////////////////

struct TEvPartitionCommonPrivate
{
    //
    // TrimFreshLog
    //

    struct TTrimFreshLogRequest
    {
    };

    struct TTrimFreshLogResponse
    {
    };

    //
    // OperationCompleted
    //

    struct TOperationCompleted
    {
        NProto::TPartitionStats Stats;

        ui64 TotalCycles = 0;
        ui64 ExecCycles = 0;

        ui64 CommitId = 0;

        TVector<TBlockRange64> AffectedRanges;
        TVector<IProfileLog::TBlockInfo> AffectedBlockInfos;
    };

    //
    // TrimFreshLogCompleted
    //

    struct TTrimFreshLogCompleted: TOperationCompleted
    {
        // Set explicitly, because a selective trim may collect nothing.
        bool SelectiveTrim = false;
        // See TSelectiveTrimPlan::CollectingCommitIds. Meaningful only if the
        // trim succeeded.
        TVector<ui64> CollectedCommitIds;
    };

    //
    // LoadFreshBlobsCompleted
    //

    struct TLoadFreshBlobsCompleted
    {
        TVector<TFreshBlob> Blobs;

        TLoadFreshBlobsCompleted(TVector<TFreshBlob> blobs)
            : Blobs(std::move(blobs))
        {}
    };

    //
    // ReadBlob
    //

    struct TReadBlobRequest
    {
        NKikimr::TLogoBlobID BlobId;
        NActors::TActorId Proxy;
        TVector<ui16> BlobOffsets;
        TGuardedSgList Sglist;
        ui32 GroupId = 0;
        const EBlobIOOrigin Origin;
        NKikimrBlobStorage::EGetHandleClass HandleClass =
            NKikimrBlobStorage::FastRead;
        TInstant Deadline;
        bool ShouldCalculateChecksums = false;
        TBlobCompressionMetadata CompressionMetadata;
        bool IsBackgroundRequest = false;

        TReadBlobRequest(
            const NKikimr::TLogoBlobID& blobId,
            NActors::TActorId proxy,
            TVector<ui16> blobOffsets,
            TGuardedSgList sglist,
            ui32 groupId,
            EBlobIOOrigin origin,
            NKikimrBlobStorage::EGetHandleClass handleClass,
            TInstant deadline,
            bool shouldCalculateChecksums,
            TBlobCompressionMetadata compressionMetadata)
            : BlobId(blobId)
            , Proxy(proxy)
            , BlobOffsets(std::move(blobOffsets))
            , Sglist(std::move(sglist))
            , GroupId(groupId)
            , Origin(origin)
            , HandleClass(handleClass)
            , Deadline(deadline)
            , ShouldCalculateChecksums(shouldCalculateChecksums)
            , CompressionMetadata(std::move(compressionMetadata))
        {}
    };

    struct TReadBlobResponse
    {
        TVector<ui32> BlockChecksums;
        ui64 ExecCycles = 0;
        std::optional<EErrorSource> ErrorSource = std::nullopt;
    };

    // TReadBlobCompleted

    struct TReadBlobCompleted
    {
        NKikimr::TLogoBlobID BlobId;
        const EBlobIOOrigin Origin;
        ui32 BytesCount = 0;
        const ui32 BytesRead;
        TDuration RequestTime;
        ui32 GroupId = 0;
        bool DeadlineSeen = false;
        std::optional<EErrorSource> ErrorSource = std::nullopt;
        ui64 BSGroupOperationId = 0;
        bool IsBackgroundRequest = false;

        TReadBlobCompleted(
            const NKikimr::TLogoBlobID& blobId,
            EBlobIOOrigin origin,
            ui32 bytesCount,
            ui32 bytesRead,
            TDuration requestTime,
            ui32 groupId)
            : BlobId(blobId)
            , Origin(origin)
            , BytesCount(bytesCount)
            , BytesRead(bytesRead)
            , RequestTime(requestTime)
            , GroupId(groupId)
        {}
    };

    //
    // DescribeBlocksCompleted
    //

    struct TDescribeBlocksCompleted
    {
        NBlobMarkers::TBlockMarks BlockMarks;
        TBlobId2CompressionMetadataMap BlobId2CompressionMetadata;

        TDescribeBlocksCompleted(
            NBlobMarkers::TBlockMarks blockMarks,
            TBlobId2CompressionMetadataMap blobId2CompressionMetadata = {})
            : BlockMarks(std::move(blockMarks))
            , BlobId2CompressionMetadata(std::move(blobId2CompressionMetadata))
        {}
    };

    //
    // Tracking long running ReadBlob and WriteBlob operations
    //

    struct TLongRunningOperation
    {
        enum EOperation
        {
            DontCare,
            ReadBlob,
            WriteBlob,
            Count,
        };
        enum class EReason
        {
            LongRunningDetected,
            FinishedOk,
            Cancelled,
        };

        const EOperation Operation;
        const bool FirstNotify;
        const EReason Reason;
        const TDuration Duration;
        const ui32 GroupId;
        const NProto::TError Error;

        TLongRunningOperation(
                EOperation operation,
                bool firstNotify,
                TDuration duration,
                ui32 groupId,
                EReason reason,
                const NProto::TError& error)
            : Operation(operation)
            , FirstNotify(firstNotify)
            , Reason(reason)
            , Duration(duration)
            , GroupId(groupId)
            , Error(error)
        {}
    };

    //
    // GetPartCounters
    //

    struct TGetPartCountersRequest
    {
        TGetPartCountersRequest() = default;
    };

    struct TGetPartCountersResponse
    {
        NActors::TActorId PartActorId;
        ui64 VolumeSystemCpu;
        ui64 VolumeUserCpu;
        TPartitionDiskCountersPtr DiskCounters;
        NBlobMetrics::TBlobLoadMetrics BlobLoadMetrics;
        NKikimrTabletBase::TMetrics TabletMetrics;

        TGetPartCountersResponse() = default;

        TGetPartCountersResponse(
                NActors::TActorId partActorId,
                ui64 volumeSystemCpu,
                ui64 volumeUserCpu,
                TPartitionDiskCountersPtr diskCounters,
                NBlobMetrics::TBlobLoadMetrics metrics,
                NKikimrTabletBase::TMetrics tabletMetrics)
            : PartActorId(partActorId)
            , VolumeSystemCpu(volumeSystemCpu)
            , VolumeUserCpu(volumeUserCpu)
            , DiskCounters(std::move(diskCounters))
            , BlobLoadMetrics(std::move(metrics))
            , TabletMetrics(std::move(tabletMetrics))
        {}
    };

    struct TPartCountersCombined
    {
        TVector<TGetPartCountersResponse> PartCounters;

        TPartCountersCombined() = default;
    };

    //
    // WriteBlob
    //
    struct TWriteBlobRequest
    {
        NActors::TActorId Proxy;

        const TPartialBlobId BlobId;
        std::variant<TGuardedSgList, TString> Data;
        // BlockSize is used to calculate checksums. If it's 0, checksums won't
        // be calculated.
        const ui32 BlockSizeForChecksums;
        const EBlobIOOrigin Origin;
        const bool Async;
        const bool CompressedSizeEstimationCandidate;
        const TInstant Deadline;

        template <typename TData>
        TWriteBlobRequest(
            TPartialBlobId blobId,
            TData data,
            ui32 blockSizeForChecksums,
            EBlobIOOrigin origin,
            bool async,
            bool compressedSizeEstimationCandidate,
            TInstant deadline = TInstant::Max())
            : BlobId(blobId)
            , Data(std::move(data))
            , BlockSizeForChecksums(blockSizeForChecksums)
            , Origin(origin)
            , Async(async)
            , CompressedSizeEstimationCandidate(
                  compressedSizeEstimationCandidate)
            , Deadline(deadline)
        {}
    };

    struct TWriteBlobResponse
    {
        TVector<ui32> BlockChecksums;
        ui64 ExecCycles = 0;
        std::optional<EErrorSource> ErrorSource = std::nullopt;
    };

    //
    // WriteBlobCompleted
    //

    struct TWriteBlobCompleted
    {
        TPartialBlobId BlobId;
        const EBlobIOOrigin Origin;
        NKikimr::TStorageStatusFlags StorageStatusFlags;
        double ApproximateFreeSpaceShare = 0;
        TDuration RequestTime;
        ui64 BSGroupOperationId = 0;
        std::optional<EErrorSource> ErrorSource;

        TWriteBlobCompleted(
            const TPartialBlobId& blobId,
            EBlobIOOrigin origin,
            NKikimr::TStorageStatusFlags storageStatusFlags,
            double approximateFreeSpaceShare,
            TDuration requestTime,
            ui64 bsGroupOperationId)
            : BlobId(blobId)
            , Origin(origin)
            , StorageStatusFlags(storageStatusFlags)
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
            , RequestTime(requestTime)
            , BSGroupOperationId(bsGroupOperationId)
        {}
    };

    //
    // PatchBlob
    //

    struct TPatchBlobRequest
    {
        NActors::TActorId Proxy;
        TPartialBlobId OriginalBlobId;
        TPartialBlobId PatchedBlobId;

        TArrayHolder<NKikimr::TEvBlobStorage::TEvPatch::TDiff> Diffs;
        ui32 DiffCount;

        bool Async = false;
        TInstant Deadline;

        TPatchBlobRequest() = default;

        TPatchBlobRequest(
                const TPartialBlobId& originalBlobId,
                const TPartialBlobId& patchedBlobId,
                TArrayHolder<NKikimr::TEvBlobStorage::TEvPatch::TDiff> diffs,
                ui32 diffCount,
                bool async,
                TInstant deadline)
            : OriginalBlobId(originalBlobId)
            , PatchedBlobId(patchedBlobId)
            , Diffs(std::move(diffs))
            , DiffCount(diffCount)
            , Async(async)
            , Deadline(deadline)
        {}
    };

    struct TPatchBlobResponse
    {
        ui64 ExecCycles = 0;
        std::optional<EErrorSource> ErrorSource = std::nullopt;
    };

    struct TPatchBlobCompleted
    {
        TPartialBlobId OriginalBlobId;
        TPartialBlobId PatchedBlobId;
        const ui32 DiffCount;
        NKikimr::TStorageStatusFlags StorageStatusFlags;
        double ApproximateFreeSpaceShare = 0;
        TDuration RequestTime;
        ui64 BSGroupOperationId = 0;
        std::optional<EErrorSource> ErrorSource = std::nullopt;

        TPatchBlobCompleted(
            const TPartialBlobId& originalBlobId,
            const TPartialBlobId& patchedBlobId,
            ui32 diffCount,
            NKikimr::TStorageStatusFlags storageStatusFlags,
            double approximateFreeSpaceShare,
            TDuration requestTime)
            : OriginalBlobId(originalBlobId)
            , PatchedBlobId(patchedBlobId)
            , DiffCount(diffCount)
            , StorageStatusFlags(storageStatusFlags)
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
            , RequestTime(requestTime)
        {}
    };

    //
    // GetFreshChannelsInfo
    //
    struct TGetFreshChannelsInfoRequest
    {
    };

    struct TGetFreshChannelsInfoResponse
    {
        NKikimr::TTabletStorageInfoPtr TabletInfo;
        ui64 ChannelsCount;
        ui64 Generation;

        TVector<EChannelPermissions> ChannelPermissions;

        TPartitionThreadSafeStatePtr SharedState;
    };


    //
    // AddFreshBlocks
    //

    struct TAddFreshBlocksRequest
    {
        ui64 CommitId;
        ui64 BlobSize;
        TPartialBlobId BlobId;
        TInstant Timestamp;
        TVector<TBlockRange32> BlockRanges;
        TVector<IWriteBlocksHandlerPtr> WriteHandlers;

        TAddFreshBlocksRequest(
                ui64 commitId,
                ui64 blobSize,
                TPartialBlobId blobId,
                TInstant timestamp,
                TVector<TBlockRange32> blockRanges,
                TVector<IWriteBlocksHandlerPtr> writeHandlers)
            : CommitId(commitId)
            , BlobSize(blobSize)
            , BlobId(blobId)
            , Timestamp(timestamp)
            , BlockRanges(std::move(blockRanges))
            , WriteHandlers(std::move(writeHandlers))
        {}
    };

    struct TAddFreshBlocksResponse
    {
    };

    //
    // ExecuteTransactions
    //

    struct TExecuteTransactions
    {
        TVector<std::unique_ptr<ITransactionBase>> Transactions;
    };

    //
    // ProcessStorageStatusFlags
    //

    struct TProcessStorageStatusFlags
    {
        NKikimr::TStorageStatusFlags Flags;
        ui32 Channel;
        ui32 Generation;
        double ApproximateFreeSpaceShare;
    };

    //
    // ReassignChannels
    //

    struct TReassignChannelsIfNeeded
    {
    };

    // Events declaration
    //

    enum EEvents
    {
        EvBegin = TBlockStorePrivateEvents::PARTITION_COMMON_START,

        BLOCKSTORE_PARTITION_COMMON_REQUESTS_PRIVATE(BLOCKSTORE_DECLARE_EVENT_IDS)

        EvLoadFreshBlobsCompleted,
        EvTrimFreshLogCompleted,
        EvReadBlobCompleted,
        EvTDescribeBlocksCompleted,
        EvLongRunningOperation,
        EvGetPartCountersRequest,
        EvGetPartCountersResponse,
        EvPartCountersCombined,
        EvPatchBlobCompleted,
        EvWriteBlobCompleted,
        EvWriteFreshBlocksCompleted,
        EvZeroFreshBlocksCompleted,
        EvExecuteTransactions,
        EvProcessStorageStatusFlags,
        EvReassignChannelsIfNeeded,

        EvEnd
    };

    static_assert(EvEnd < (int)TBlockStorePrivateEvents::PARTITION_COMMON_END,
        "EvEnd expected to be < TBlockStorePrivateEvents::PARTITION_COMMON_END");

    BLOCKSTORE_PARTITION_COMMON_REQUESTS_PRIVATE(BLOCKSTORE_DECLARE_EVENTS)

    using TEvLoadFreshBlobsCompleted = TResponseEvent<TLoadFreshBlobsCompleted, EvLoadFreshBlobsCompleted>;
    using TEvTrimFreshLogCompleted = TResponseEvent<TTrimFreshLogCompleted, EvTrimFreshLogCompleted>;
    using TEvReadBlobCompleted = TResponseEvent<TReadBlobCompleted, EvReadBlobCompleted>;
    using TEvDescribeBlocksCompleted = TResponseEvent<TDescribeBlocksCompleted, EvTDescribeBlocksCompleted>;
    using TEvLongRunningOperation = TRequestEvent<TLongRunningOperation, EvLongRunningOperation>;
    using TEvGetPartCountersRequest =
        TRequestEvent<TGetPartCountersRequest, EvGetPartCountersRequest>;
    using TEvGetPartCountersResponse =
        TResponseEvent<TGetPartCountersResponse, EvGetPartCountersResponse>;
    using TEvPartCountersCombined =
        TResponseEvent<TPartCountersCombined, EvPartCountersCombined>;
    using TEvWriteBlobCompleted =
        TResponseEvent<TWriteBlobCompleted, EvWriteBlobCompleted>;

    using TEvPatchBlobCompleted =
        TResponseEvent<TPatchBlobCompleted, EvPatchBlobCompleted>;

    using TEvWriteFreshBlocksCompleted =
        TResponseEvent<TOperationCompleted, EvWriteFreshBlocksCompleted>;

    using TEvZeroFreshBlocksCompleted =
        TResponseEvent<TOperationCompleted, EvZeroFreshBlocksCompleted>;

    using TEvExecuteTransactions =
        TRequestEvent<TExecuteTransactions, EvExecuteTransactions>;
    using TEvProcessStorageStatusFlags =
        TRequestEvent<TProcessStorageStatusFlags, EvProcessStorageStatusFlags>;

    using TEvReassignChannelsIfNeeded =
        TRequestEvent<TReassignChannelsIfNeeded, EvReassignChannelsIfNeeded>;
};

}   // namespace NCloud::NBlockStore::NStorage
