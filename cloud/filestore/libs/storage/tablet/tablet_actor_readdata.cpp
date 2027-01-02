#include "tablet_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/diagnostics/throttler_info_serializer.h>
#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/storage/tablet/model/profile_log_events.h>
#include <cloud/filestore/libs/storage/tablet/model/split_range.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/datetime/base.h>
#include <util/datetime/cputimer.h>
#include <util/generic/algorithm.h>
#include <util/generic/cast.h>
#include <util/generic/hash.h>
#include <util/generic/set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

bool ShouldReadBlobs(const TVector<TBlockDataRef>& blocks)
{
    for (const auto& block: blocks) {
        if (block.BlobId) {
            return true;
        }
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

void ApplyBytes(const TBlockBytes& bytes, TStringBuf blockData)
{
    for (const auto& interval: bytes.Intervals) {
        memcpy(
            const_cast<char*>(blockData.data()) + interval.OffsetInBlock,
            interval.Data.data(),
            interval.Data.size());
    }
}

void ApplyBytes(
    const TString& LogTag,
    const TByteRange& byteRange,
    TVector<TBlockBytes> bytes,
    IBlockBuffer& buffer)
{
    TABLET_VERIFY(byteRange.IsAligned());
    for (ui32 i = 0; i < byteRange.AlignedBlockCount(); ++i) {
        ApplyBytes(bytes[i], buffer.GetBlock(i));
    }
}

////////////////////////////////////////////////////////////////////////////////

void FillDescribeDataResponse(
    const TTabletStorageInfo& info,
    const ui64 tabletId,
    const ui32 blockSize,
    const TByteRange& responseRange,
    const TTxIndexTablet::TReadData& args,
    NProtoPrivate::TDescribeDataResponse* record)
{
    // metadata

    record->SetFileSize(args.Node->Attrs.GetSize());

    // data

    using TBlocks = TVector<TBlockDataRef>;
    // using TMap to make responses more stable and, thus, easier to test
    TMap<TPartialBlobId, TBlocks> blobBlocks;
    NProtoPrivate::TFreshDataRange freshRange;
    for (ui64 i = 0; i < args.Blocks.size(); ++i) {
        const auto& block = args.Blocks[i];
        const ui64 curOffset = args.ActualRange().Offset + i * blockSize;
        const TByteRange blockByteRange(curOffset, blockSize, blockSize);
        if (!responseRange.Overlaps(blockByteRange)) {
            continue;
        }

        const auto& bytes = args.Bytes[i];

        if (!block.BlobId && block.MinCommitId) {
            // it's a fresh block
            if (freshRange.GetContent()) {
                ui64 endOffset =
                    freshRange.GetOffset() + freshRange.GetContent().size();
                if (endOffset < curOffset) {
                    *record->AddFreshDataRanges() = std::move(freshRange);
                    freshRange.Clear();
                }
            }

            if (!freshRange.GetContent()) {
                freshRange.SetOffset(curOffset);
            }

            // applying fresh byte ranges that intersect with our current
            // block
            auto target = args.Buffer->GetBlock(i);
            ApplyBytes(bytes, target);
            freshRange.MutableContent()->append(target);

            continue;
        }

        if (freshRange.GetContent()) {
            // adding our current fresh range to the response
            *record->AddFreshDataRanges() = std::move(freshRange);
            freshRange.Clear();
        }

        if (block.BlobId) {
            // it's a block that should be read from a blob
            blobBlocks[block.BlobId].push_back(block);
        }

        // adding all fresh byte ranges that intersect with our current
        // block to the response
        for (const auto& interval: bytes.Intervals) {
            auto& byteRange = *record->AddFreshDataRanges();
            byteRange.SetOffset(curOffset + interval.OffsetInBlock);
            byteRange.SetContent(interval.Data);
        }
    }

    if (freshRange.GetContent()) {
        *record->AddFreshDataRanges() = std::move(freshRange);
        freshRange.Clear();
    }

    for (const auto& x: blobBlocks) {
        auto& piece = *record->AddBlobPieces();
        LogoBlobIDFromLogoBlobID(
            MakeBlobId(tabletId, x.first),
            piece.MutableBlobId());

        piece.SetBSGroupId(info.GroupFor(
            x.first.Channel(),
            x.first.Generation()));

        const auto* compressionInfo = args.CompressionInfos.FindPtr(x.first);
        if (compressionInfo) {
            *piece.MutableCompressionInfo() = *compressionInfo;
        }

        // joining adjacent ranges from this blob
        NProtoPrivate::TRangeInBlob rangeInBlob;
        ui32 prevBlobOffset = 0;
        for (const auto& b: x.second) {
            const auto curOffset =
                static_cast<ui64>(b.BlockIndex) * blockSize;
            if (rangeInBlob.GetLength()) {
                const ui64 endOffset =
                    rangeInBlob.GetOffset() + rangeInBlob.GetLength();

                // if either Offsets are not adjacent or BlobOffsets are
                // not adjacent, we should start a new range
                if (endOffset < curOffset
                        || prevBlobOffset + 1 != b.BlobOffset)
                {
                    *piece.AddRanges() = std::move(rangeInBlob);
                    rangeInBlob.Clear();
                }
            }

            if (!rangeInBlob.GetLength()) {
                rangeInBlob.SetOffset(curOffset);
                rangeInBlob.SetBlobOffset(b.BlobOffset * blockSize);
            }

            rangeInBlob.SetLength(rangeInBlob.GetLength() + blockSize);
            prevBlobOffset = b.BlobOffset;
        }

        if (rangeInBlob.GetLength()) {
            *piece.AddRanges() = std::move(rangeInBlob);
            rangeInBlob.Clear();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TReadDataVisitor final
    : public IFreshBlockVisitor
    , public IMixedBlockVisitor
    , public ILargeBlockVisitor
    , public IFreshBytesVisitor
{
private:
    const TString& LogTag;
    TTxIndexTablet::TReadData& Args;
    bool ApplyingByteLayer = false;

public:
    TReadDataVisitor(const TString& logTag, TTxIndexTablet::TReadData& args)
        : LogTag(logTag)
        , Args(args)
    {
        TABLET_VERIFY(Args.ActualRange().IsAligned());
    }

    void Accept(const TBlock& block, const TBlockDataHolder& blockData) override
    {
        TABLET_VERIFY(!ApplyingByteLayer);

        ui32 blockOffset = block.BlockIndex - Args.ActualRange().FirstBlock();
        TABLET_VERIFY(blockOffset < Args.ActualRange().BlockCount());

        auto& prev = Args.Blocks[blockOffset];
        if (Update(prev, block, {}, 0)) {
            Args.Buffer->SetBlock(blockOffset, blockData.GetBlockData());
        }
    }

    void Accept(
        const TBlock& block,
        const TPartialBlobId& blobId,
        ui32 blobOffset)
    {
        TABLET_VERIFY(!ApplyingByteLayer);
        TABLET_VERIFY(blobId);

        ui32 blockOffset = block.BlockIndex - Args.ActualRange().FirstBlock();
        TABLET_VERIFY(blockOffset < Args.ActualRange().BlockCount());

        auto& prev = Args.Blocks[blockOffset];
        if (Update(prev, block, blobId, blobOffset)) {
            Args.Buffer->ClearBlock(blockOffset);
        }
    }

    void Accept(
        const TBlock& block,
        const TPartialBlobId& blobId,
        ui32 blobOffset,
        ui32 blocksCount) override
    {
        Accept(block, blobId, blobOffset);

        if (blocksCount > 1) {
            auto b = block;
            while (--blocksCount > 0) {
                b.BlockIndex++;
                blobOffset++;

                Accept(b, blobId, blobOffset);
            }
        }
    }

    void Accept(const TBlockDeletion& deletion) override
    {
        TABLET_VERIFY(!ApplyingByteLayer);

        ui32 blockOffset = deletion.BlockIndex - Args.ActualRange().FirstBlock();
        TABLET_VERIFY(blockOffset < Args.ActualRange().BlockCount());

        auto& prev = Args.Blocks[blockOffset];
        if (prev.MinCommitId < deletion.CommitId) {
            prev = {};
            Args.Buffer->ClearBlock(blockOffset);
        }
    }

    void Accept(const TBytes& bytes, TStringBuf data) override
    {
        ApplyingByteLayer = true;

        const auto firstBlockOffset =
            Args.ActualRange().FirstBlock() * Args.ActualRange().BlockSize;
        ui64 i = 0;

        while (i < bytes.Length) {
            auto offset = bytes.Offset + i;
            auto relOffset = offset - firstBlockOffset;
            auto blockIndex = relOffset / Args.ActualRange().BlockSize;
            auto offsetInBlock =
                relOffset - blockIndex * Args.ActualRange().BlockSize;
            // FreshBytes should be organized in such a way that newer commits
            // for the same bytes will be visited later than older commits, so
            // tracking individual byte commit ids is not needed
            auto& prev = Args.Blocks[blockIndex];
            auto next = Min<ui32>(
                bytes.Length,
                (blockIndex + 1) * Args.ActualRange().BlockSize
            );
            if (prev.MinCommitId < bytes.MinCommitId) {
                Args.Bytes[blockIndex].Intervals.push_back({
                    IntegerCast<ui32>(offsetInBlock),
                    TString(data.data() + i, next - i)
                });
            }

            i = next;
        }
    }

private:
    bool Update(
        TBlockDataRef& prev,
        const TBlock& block,
        const TPartialBlobId& blobId,
        ui32 blobOffset)
    {
        if (prev.MinCommitId < block.MinCommitId) {
            memcpy(&prev, &block, sizeof(TBlock));
            prev.BlobId = blobId;
            prev.BlobOffset = blobOffset;
            return true;
        }
        return false;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TReadDataActor final
    : public TActorBootstrapped<TReadDataActor>
{
private:
    const ITraceSerializerPtr TraceSerializer;
    const TString LogTag;
    const TString FileSystemId;
    const bool ShouldCalculateChecksums;
    const ui32 BlockSize;
    const TActorId Tablet;
    const TRequestInfoPtr RequestInfo;
    const ui64 CommitId;
    const ui64 NodeId;
    const TByteRange OriginByteRange;
    const TByteRange ActualRange;
    const ui64 TotalSize;
    const TVector<TBlockDataRef> Blocks;
    const TBlobCompressionInfoMap CompressionInfos;
    TVector<TBlockBytes> Bytes;
    const IBlockBufferPtr Buffer;
    /*const*/ TSet<ui32> MixedBlocksRanges;
    IProfileLogPtr ProfileLog;
    NProto::TBackendInfo BackendInfo;
    NProto::TProfileLogRequestInfo ProfileLogRequest;
    const bool ExternalReadDataPayload;

public:
    TReadDataActor(
        ITraceSerializerPtr traceSerializer,
        TString logTag,
        TString fileSystemId,
        bool shouldCalculateChecksums,
        ui32 blockSize,
        TActorId tablet,
        TRequestInfoPtr requestInfo,
        ui64 commitId,
        ui64 nodeId,
        TByteRange originByteRange,
        TByteRange actualRange,
        ui64 totalSize,
        TVector<TBlockDataRef> blocks,
        TBlobCompressionInfoMap compressionInfos,
        TVector<TBlockBytes> bytes,
        IBlockBufferPtr buffer,
        TSet<ui32> mixedBlocksRanges,
        IProfileLogPtr profileLog,
        NProto::TBackendInfo backendInfo,
        NProto::TTProfileLogRequestInfo profileLogRequest,
        bool externalReadDataPayload);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void ReadBlob(const TActorContext& ctx);
    void HandleReadBlobResponse(
        const TEvIndexTabletPrivate::TEvReadBlobResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        const NProto::TError& error = {});
};

////////////////////////////////////////////////////////////////////////////////

TReadDataActor::TReadDataActor(
        ITraceSerializerPtr traceSerializer,
        TString logTag,
        TString fileSystemId,
        bool shouldCalculateChecksums,
        ui32 blockSize,
        TActorId tablet,
        TRequestInfoPtr requestInfo,
        ui64 commitId,
        ui64 nodeId,
        TByteRange originByteRange,
        TByteRange actualRange,
        ui64 totalSize,
        TVector<TBlockDataRef> blocks,
        TBlobCompressionInfoMap compressionInfos,
        TVector<TBlockBytes> bytes,
        IBlockBufferPtr buffer,
        TSet<ui32> mixedBlocksRanges,
        IProfileLogPtr profileLog,
        NProto::TBackendInfo backendInfo,
        NProto::TTProfileLogRequestInfo profileLogRequest,
        bool externalReadDataPayload)
    : TraceSerializer(std::move(traceSerializer))
    , LogTag(std::move(logTag))
    , FileSystemId(std::move(fileSystemId))
    , ShouldCalculateChecksums(shouldCalculateChecksums)
    , BlockSize(blockSize)
    , Tablet(tablet)
    , RequestInfo(std::move(requestInfo))
    , CommitId(commitId)
    , NodeId(nodeId)
    , OriginByteRange(originByteRange)
    , ActualRange(actualRange)
    , TotalSize(totalSize)
    , Blocks(std::move(blocks))
    , CompressionInfos(std::move(compressionInfos))
    , Bytes(std::move(bytes))
    , Buffer(std::move(buffer))
    , MixedBlocksRanges(std::move(mixedBlocksRanges))
    , ProfileLog(std::move(profileLog))
    , BackendInfo(std::move(backendInfo))
    , ProfileLogRequest(std::move(profileLogRequest))
    , ExternalReadDataPayload(externalReadDataPayload)
{
    TABLET_VERIFY(ActualRange.IsAligned());
}

void TReadDataActor::Bootstrap(const TActorContext& ctx)
{
    FILESTORE_TRACK(
        RequestReceived_TabletWorker,
        RequestInfo->CallContext,
        "ReadData");

    ReadBlob(ctx);
    Become(&TThis::StateWork);
}

void TReadDataActor::ReadBlob(const TActorContext& ctx)
{
    using TBlocksByBlob = THashMap<
        TPartialBlobId,
        TVector<TReadBlob::TBlock>,
        TPartialBlobIdHash
    >;

    TBlocksByBlob blocksByBlob;

    ui32 blockOffset = 0;
    for (const auto& block: Blocks) {
        ++blockOffset;

        if (!block.BlobId) {
            continue;
        }

        blocksByBlob[block.BlobId].emplace_back(block.BlobOffset, blockOffset - 1);
    }

    auto request = std::make_unique<TEvIndexTabletPrivate::TEvReadBlobRequest>(
        RequestInfo->CallContext);
    request->Buffer = Buffer;

    auto comparer = [] (const auto& l, const auto& r) {
        return l.BlobOffset < r.BlobOffset;
    };

    for (auto& [blobId, blocks]: blocksByBlob) {
        Sort(blocks, comparer);
        request->Blobs.emplace_back(
            blobId,
            std::move(blocks),
            CloneCompressionInfo(CompressionInfos.FindPtr(blobId)));
    }

    NCloud::Send(ctx, Tablet, std::move(request));
}

void TReadDataActor::HandleReadBlobResponse(
    const TEvIndexTabletPrivate::TEvReadBlobResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    ApplyBytes(LogTag, ActualRange, std::move(Bytes), *Buffer);
    ReplyAndDie(ctx, msg->GetError());
}

void TReadDataActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    ReplyAndDie(ctx, MakeError(E_REJECTED, "tablet is shutting down"));
}

void TReadDataActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    {
        // notify tablet
        using TCompletion = TEvIndexTabletPrivate::TEvReadDataCompleted;
        auto response = std::make_unique<TCompletion>(
            error,
            std::move(MixedBlocksRanges),
            CommitId,
            NodeId,
            1,
            OriginByteRange.Length,
            ctx.Now() - RequestInfo->StartedTs,
            BackendInfo.GetIsOverloaded());

        NCloud::Send(ctx, Tablet, std::move(response));
    }

    FILESTORE_TRACK(
        ResponseSent_TabletWorker,
        RequestInfo->CallContext,
        "ReadData");

    if (RequestInfo->Sender != Tablet) {
        // reply to caller
        auto response = std::make_unique<TEvService::TEvReadDataResponse>(error);
        if (SUCCEEDED(error.GetCode())) {
            TRcBuf externalPayload;
            if (ExternalReadDataPayload) {
                externalPayload = CopyFileData<TRcBuf>(
                    LogTag,
                    OriginByteRange,
                    ActualRange,
                    TotalSize,
                    *Buffer,
                    ctx.ActorSystem()->GetRcBufAllocator());
            } else {
                *response->Record.MutableBuffer() = CopyFileData<TString>(
                    LogTag,
                    OriginByteRange,
                    ActualRange,
                    TotalSize,
                    *Buffer);
            }

            if (ShouldCalculateChecksums) {
                CalculateChecksums(
                    ExternalReadDataPayload ? TStringBuf(
                                                  externalPayload.GetData(),
                                                  externalPayload.Size())
                                            : response->Record.GetBuffer(),
                    BlockSize,
                    true /* ignoreBufferOverflow */,
                    FileSystemId,
                    ProfileLogRequest);
            }

            if (ExternalReadDataPayload) {
                response->Record.SetLength(externalPayload.Size());
                response->AddPayload(TRope(std::move(externalPayload)));
            }
        }

        const bool builtTraceInfo = BuildTraceInfo(
            TraceSerializer,
            RequestInfo->CallContext,
            response->Record);
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s ReadData: #%lu completed (%s), trace-info: %d",
            LogTag.c_str(),
            RequestInfo->CallContext->RequestId,
            FormatError(response->Record.GetError()).c_str(),
            builtTraceInfo);
        BuildThrottlerInfo(*RequestInfo->CallContext, response->Record);
        *response->Record.MutableHeaders()->MutableBackendInfo() =
            std::move(BackendInfo);

        NCloud::Reply(ctx, *RequestInfo, std::move(response));
    }

    FinalizeProfileLogRequestInfo(
        std::move(ProfileLogRequest),
        ctx.Now(),
        FileSystemId,
        error,
        ProfileLog);

    Die(ctx);
}

STFUNC(TReadDataActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvIndexTabletPrivate::TEvReadBlobResponse, HandleReadBlobResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

template <typename TReadRequest>
NProto::TError ValidateRequest(
    const TReadRequest& request,
    ui32 blockSize,
    ui32 maxFileBlocks)
{
    const TByteRange range(
        request.GetOffset(),
        request.GetLength(),
        blockSize
    );

    if (auto error = ValidateRange(range, maxFileBlocks); HasError(error)) {
        return error;
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleReadData(
    const TEvService::TEvReadDataRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    NProto::TProfileLogRequestInfo profileLogRequest;
    InitTabletProfileLogRequestInfo(
        profileLogRequest,
        EFileStoreRequest::ReadData,
        msg->Record,
        ctx.Now(),
        BehaveAsShard(msg->Record.GetHeaders()));

    auto validator = [&] (const NProto::TReadDataRequest& request) {
        return ValidateRequest(
            request,
            GetBlockSize(),
            Config->GetMaxFileBlocks());
    };

    if (!AcceptRequest<TEvService::TReadDataMethod>(ev, ctx, validator)) {
        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(E_REJECTED, "not accepted"),
            ProfileLog);
        return;
    }

    // either rejected or put in the queue
    if (ThrottleIfNeeded<TEvService::TReadDataMethod>(ev, ctx)) {
        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(E_REJECTED, "throttled"),
            ProfileLog);
        return;
    }

    const TByteRange byteRange(
        msg->Record.GetOffset(),
        msg->Record.GetLength(),
        GetBlockSize()
    );

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    AddInFlightRequest<TEvService::TReadDataMethod>(*requestInfo);

    TByteRange alignedByteRange = byteRange.AlignedSuperRange();
    auto blockBuffer = CreateBlockBuffer(alignedByteRange);

    ExecuteTx<TReadData>(
        ctx,
        std::move(requestInfo),
        msg->Record,
        byteRange,
        alignedByteRange,
        std::move(blockBuffer),
        false /* describeOnly */,
        std::move(profileLogRequest));
}

void TIndexTabletActor::HandleReadDataCompleted(
    const TEvIndexTabletPrivate::TEvReadDataCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    ReleaseMixedBlocks(msg->MixedBlocksRanges);
    TABLET_VERIFY(TryReleaseCollectBarrier(msg->CommitId));
    WorkerActors.erase(ev->Sender);

    Metrics->ReadData.Update(msg->Count, msg->Size, msg->Time);
    const bool accessUpdated = UpdateAccessStats(
        msg->NodeId,
        NProto::E_REGULAR_NODE,
        ctx.Now());
    const bool latencyUpdated = UpdateLatencyStats(
        msg->NodeId,
        NProto::E_REGULAR_NODE,
        EFileStoreRequest::ReadData,
        ctx.Now(),
        msg->Time);

    if (!accessUpdated || !latencyUpdated) {
        ReportDiagnosticStatsInsertFailed();
    }
    if (msg->IsOverloaded) {
        Metrics->OverloadedCount.fetch_add(1, std::memory_order_relaxed);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleDescribeData(
    const TEvIndexTablet::TEvDescribeDataRequest::TPtr& ev,
    const TActorContext& ctx)
{
    if (Config->GetFakeDescribeDataEnabled()) {
        HandleFakeDescribeData(ev, ctx);
        return;
    }

    auto* msg = ev->Get();

    NProto::TProfileLogRequestInfo profileLogRequest;
    InitTabletProfileLogRequestInfo(
        profileLogRequest,
        EFileStoreRequest::DescribeData,
        msg->Record,
        ctx.Now(),
        BehaveAsShard(msg->Record.GetHeaders()));

    auto validator = [&] (const NProtoPrivate::TDescribeDataRequest& request) {
        return ValidateRequest(
            request,
            GetBlockSize(),
            Config->GetMaxFileBlocks());
    };

    auto* session =
        AcceptRequest<TEvIndexTablet::TDescribeDataMethod>(ev, ctx, validator);
    if (!session) {
        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(E_REJECTED, "not accepted"),
            ProfileLog);
        return;
    }

    if (Config->GetMultipleStageRequestThrottlingEnabled() &&
        ThrottleIfNeeded<TEvIndexTablet::TDescribeDataMethod>(ev, ctx))
    {
        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(E_REJECTED, "throttled"),
            ProfileLog);
        return;
    }

    const TByteRange byteRange(
        msg->Record.GetOffset(),
        msg->Record.GetLength(),
        GetBlockSize()
    );

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    auto* handle = FindHandle(msg->Record.GetHandle());
    const ui64 nodeId = handle ? handle->GetNodeId() : InvalidNodeId;
    const ui64 commitId = handle
        ? handle->GetCommitId()
        : GetCurrentCommitId();

    NProtoPrivate::TDescribeDataResponse result;
    const bool filled = TryFillDescribeResult(
        nodeId,
        msg->Record.GetHandle(),
        commitId,
        byteRange,
        &result);

    if (filled) {
        // Cache hits bypass ValidateTx_ReadData.
        if (handle && handle->Session == session &&
            HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_READ))
        {
            session->HandleStatsByNode.AcknowledgeGuestCacheInvalidation(
                *handle);
        }
        RegisterDescribe(nodeId, msg->Record.GetHandle(), byteRange);

        auto response =
            std::make_unique<TEvIndexTablet::TEvDescribeDataResponse>();
        response->Record = std::move(result);

        CompleteResponse<TEvIndexTablet::TDescribeDataMethod>(
            response->Record,
            requestInfo->CallContext,
            ctx);

        const bool accessUpdated = UpdateAccessStats(
            nodeId,
            NProto::E_REGULAR_NODE,
            ctx.Now());
        const bool latencyUpdated = UpdateLatencyStats(
            nodeId,
            NProto::E_REGULAR_NODE,
            EFileStoreRequest::DescribeData,
            ctx.Now(),
            ctx.Now() - requestInfo->StartedTs);

        if (!accessUpdated || !latencyUpdated) {
            ReportDiagnosticStatsInsertFailed();
        }

        NCloud::Reply(ctx, *requestInfo, std::move(response));

        Metrics->ReadAheadCacheHitCount.fetch_add(1, std::memory_order_relaxed);
        Metrics->DescribeData.Update(
            1,
            byteRange.Length,
            ctx.Now() - requestInfo->StartedTs);

        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(S_OK),
            ProfileLog);

        return;
    }

    AddInFlightRequest<TEvIndexTablet::TDescribeDataMethod>(*requestInfo);

    TByteRange alignedByteRange = byteRange.AlignedSuperRange();
    auto blockBuffer = CreateLazyBlockBuffer(alignedByteRange);

    ExecuteTx<TReadData>(
        ctx,
        std::move(requestInfo),
        msg->Record,
        byteRange,
        alignedByteRange,
        std::move(blockBuffer),
        true /* describeOnly */,
        std::move(profileLogRequest));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::ValidateTx_ReadData(
    const TActorContext& ctx,
    TTxIndexTablet::TReadData& args)
{
    auto* session = FindSession(
        args.ClientId,
        args.SessionId,
        args.SessionSeqNo);
    if (!session) {
        args.Error = ErrorInvalidSession(
            args.ClientId,
            args.SessionId,
            args.SessionSeqNo);
        return false;
    }

    if (Config->GetAllowHandlelessIO()) {
        if (args.ExplicitNodeId == InvalidNodeId) {
            args.Error = ErrorInvalidTarget(args.ExplicitNodeId);
            return false;
        }
        args.NodeId = args.ExplicitNodeId;
        args.CommitId = GetCurrentCommitId();
    } else {
        auto* handle = FindHandle(args.Handle);
        if (!handle) {
            args.Error = ErrorHandleNotFound(ctx, args.Handle);
            return false;
        }
        if (handle->Session != session) {
            args.Error = ErrorInvalidHandle(args.Handle);
            return false;
        }

        if (!HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_READ))
        {
            args.Error = ErrorInvalidHandle(args.Handle);
            return false;
        }

        session->HandleStatsByNode.AcknowledgeGuestCacheInvalidation(*handle);
        args.NodeId = handle->GetNodeId();
        args.CommitId = handle->GetCommitId();
    }

    if (!UnconfirmedRecoveryReady &&
        HasDataOverlapWithUnconfirmed(args.NodeId, args.OriginByteRange))
    {
        args.Error = MakeError(
            E_REJECTED,
            "read overlaps with unconfirmed recovery data");
        return false;
    }

    if (args.DescribeOnly) {
        // initializing args.ReadAheadRange in an ugly way since TMaybe doesn't
        // support classes which don't have an assignment operator
        auto readAheadRange = RegisterDescribe(
            args.NodeId,
            args.Handle,
            args.AlignedByteRange);
        if (readAheadRange.Defined()) {
            args.ReadAheadRange.ConstructInPlace(*readAheadRange);
            args.Blocks.resize(args.ActualRange().BlockCount());
            args.Bytes.resize(args.ActualRange().BlockCount());
            args.Buffer = CreateLazyBlockBuffer(args.ActualRange());
        }
    }

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s[%s] ReadNodeData @%lu [%lu] %s",
        LogTag.c_str(),
        session->GetSessionId().c_str(),
        args.Handle,
        args.NodeId,
        args.ActualRange().Describe().c_str());

    if (args.CommitId == InvalidCommitId) {
        args.CommitId = GetCurrentCommitId();
    }

    return true;
}

bool TIndexTabletActor::PrepareTx_ReadData(
    const TActorContext& ctx,
    INodeIndexTabletDatabase& db,
    TTxIndexTablet::TReadData& args)
{
    Y_UNUSED(ctx);

    bool ready = true;
    if (!ReadNode(db, args.NodeId, args.CommitId, args.Node)) {
        ready = false;
    } else {
        // it is possible to explicitly pass a nodeId that is non-existentin
        // the handleless mode. This should not lead to a TABLET_VERIFY
        TABLET_VERIFY(args.Node || Config->GetAllowHandlelessIO());
        if (!args.Node) {
            args.Error = ErrorInvalidTarget(args.NodeId);
            return true;
        }
    }

    TSet<ui32> ranges;
    SplitRange(
        args.ActualRange().FirstBlock(),
        args.ActualRange().BlockCount(),
        GetBlockGroupSize(),
        [&] (ui32 blockOffset, ui32 blocksCount) {
            ranges.insert(GetMixedRangeIndex(
                args.NodeId,
                IntegerCast<ui32>(args.ActualRange().FirstBlock() + blockOffset),
                blocksCount));
        });

    for (ui32 rangeId: ranges) {
        if (!args.MixedBlocksRanges.count(rangeId)) {
            if (LoadMixedBlocks(db, rangeId)) {
                args.MixedBlocksRanges.insert(rangeId);
            } else {
                ready = false;
            }
        }
    }

    if (!ready) {
        return false;
    }

    //
    // NodeId might be missing in the original request but at this stage we
    // have already read the Node and we can properly set NodeId in all request
    // ranges.
    //

    UpdateRangeNodeIds(args.ProfileLogRequest, args.Node->NodeId);

    TReadDataVisitor visitor(LogTag, args);

    FindFreshBlocks(
        visitor,
        args.NodeId,
        args.CommitId,
        args.ActualRange().FirstBlock(),
        args.ActualRange().BlockCount());

    SplitRange(
        args.ActualRange().FirstBlock(),
        args.ActualRange().BlockCount(),
        GetBlockGroupSize(),
        [&] (ui32 blockOffset, ui32 blocksCount) {
            FindMixedBlocks(
                visitor,
                args.NodeId,
                args.CommitId,
                IntegerCast<ui32>(args.ActualRange().FirstBlock() + blockOffset),
                blocksCount);
        });

    FindLargeBlocks(
        visitor,
        args.NodeId,
        args.CommitId,
        args.ActualRange().FirstBlock(),
        args.ActualRange().BlockCount());

    // calling FindFreshBytes after FindFreshBlocks and FindMixedBlocks is
    // important since we compare bytes.MinCommitId with the corresponding
    // blocks' MinCommitIds and keep only those fresh byte ranges whose
    // MinCommitIds are newer than block MinCommitIds
    FindFreshBytes(
        visitor,
        args.NodeId,
        args.CommitId,
        args.ActualRange());

    TPartialBlobId prevBlobId;
    for (ui32 i = 0; i < args.Blocks.size(); ++i) {
        const auto& blobId = args.Blocks[i].BlobId;
        if (!blobId || blobId == prevBlobId) {
            continue;
        }
        prevBlobId = blobId;

        if (args.CompressionInfos.contains(blobId)) {
            continue;
        }

        const auto rangeId = GetMixedRangeIndex(
            args.NodeId,
            IntegerCast<ui32>(args.ActualRange().FirstBlock() + i));
        const auto* compressionInfo = FindBlobCompressionInfo(rangeId, blobId);
        if (compressionInfo) {
            args.CompressionInfos.emplace(blobId, *compressionInfo);
        }
    }

    return true;
}

void TIndexTabletActor::CompleteTx_ReadData(
    const TActorContext& ctx,
    TTxIndexTablet::TReadData& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    Y_DEFER {
        ReleaseMixedBlocks(args.MixedBlocksRanges);
    };

    if (args.DescribeOnly && !HasError(args.Error)) {
        if (args.ReadAheadRange) {
            NProtoPrivate::TDescribeDataResponse record;
            FillDescribeDataResponse(
                *Info(),
                TabletID(),
                GetBlockSize(),
                *args.ReadAheadRange,
                args,
                &record);
            RegisterReadAheadResult(
                args.NodeId,
                args.Handle,
                *args.ReadAheadRange,
                record);
        }

        auto response =
            std::make_unique<TEvIndexTablet::TEvDescribeDataResponse>();
        auto& record = response->Record;
        FillDescribeDataResponse(
            *Info(),
            TabletID(),
            GetBlockSize(),
            args.AlignedByteRange,
            args,
            &record);

        CompleteResponse<TEvIndexTablet::TDescribeDataMethod>(
            response->Record,
            args.RequestInfo->CallContext,
            ctx);

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));

        Metrics->DescribeData.Update(
            1,
            args.OriginByteRange.Length,
            ctx.Now() - args.RequestInfo->StartedTs);

        const bool accessUpdated = UpdateAccessStats(
            args.NodeId,
            NProto::E_REGULAR_NODE,
            ctx.Now());
        const bool latencyUpdated = UpdateLatencyStats(
            args.NodeId,
            NProto::E_REGULAR_NODE,
            EFileStoreRequest::DescribeData,
            ctx.Now(),
            ctx.Now() - args.RequestInfo->StartedTs);

        if (!accessUpdated || !latencyUpdated) {
            ReportDiagnosticStatsInsertFailed();
        }

        FinalizeProfileLogRequestInfo(
            std::move(args.ProfileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(S_OK),
            ProfileLog);

        return;
    }

    if (HasError(args.Error)) {
        if (args.DescribeOnly) {
            auto response =
                std::make_unique<TEvIndexTablet::TEvDescribeDataResponse>(args.Error);
            CompleteResponse<TEvIndexTablet::TDescribeDataMethod>(
                response->Record,
                args.RequestInfo->CallContext,
                ctx);

            NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        } else {
            auto response =
                std::make_unique<TEvService::TEvReadDataResponse>(args.Error);
            CompleteResponse<TEvService::TReadDataMethod>(
                response->Record,
                args.RequestInfo->CallContext,
                ctx);

            NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        }

        FinalizeProfileLogRequestInfo(
            std::move(args.ProfileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            args.Error,
            ProfileLog);

        return;
    }

    if (!ShouldReadBlobs(args.Blocks)) {
        ApplyBytes(
            LogTag,
            args.ActualRange(),
            std::move(args.Bytes),
            *args.Buffer);

        auto response = std::make_unique<TEvService::TEvReadDataResponse>();
        TRcBuf externalPayload;
        bool useExternalPayload = Config->GetExternalReadDataPayload();
        if (useExternalPayload) {
            externalPayload = CopyFileData<TRcBuf>(
                LogTag,
                args.OriginByteRange,
                args.ActualRange(),
                args.Node->Attrs.GetSize(),
                *args.Buffer,
                ctx.ActorSystem()->GetRcBufAllocator());
        } else {
            *response->Record.MutableBuffer() = CopyFileData<TString>(
                LogTag,
                args.OriginByteRange,
                args.ActualRange(),
                args.Node->Attrs.GetSize(),
                *args.Buffer);
        }

        if (Config->GetBlockChecksumsInProfileLogEnabled()) {
            CalculateChecksums(
                useExternalPayload ? TStringBuf(
                                         externalPayload.GetData(),
                                         externalPayload.Size())
                                   : response->Record.GetBuffer(),
                GetBlockSize(),
                true /* ignoreBufferOverflow */,
                GetFileSystemId(),
                args.ProfileLogRequest);
        }

        if (useExternalPayload) {
            response->Record.SetLength(externalPayload.Size());
            response->AddPayload(TRope(std::move(externalPayload)));
        }

        CompleteResponse<TEvService::TReadDataMethod>(
            response->Record,
            args.RequestInfo->CallContext,
            ctx);

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));

        FinalizeProfileLogRequestInfo(
            std::move(args.ProfileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(S_OK),
            ProfileLog);

        const bool accessUpdated = UpdateAccessStats(
            args.NodeId,
            NProto::E_REGULAR_NODE,
            ctx.Now());
        const bool latencyUpdated = UpdateLatencyStats(
            args.NodeId,
            NProto::E_REGULAR_NODE,
            EFileStoreRequest::ReadData,
            ctx.Now(),
            ctx.Now() - args.RequestInfo->StartedTs);

        if (!accessUpdated || !latencyUpdated) {
            ReportDiagnosticStatsInsertFailed();
        }

        return;
    }

    AcquireCollectBarrier(args.CommitId);

    NProto::TBackendInfo backendInfo;
    BuildBackendInfo(
        *Config,
        *SystemCounters,
        GetFileSystemId(),
        false /* isFastShard */,
        Metrics->CPUUsageRate,
        &backendInfo);

    auto actor = std::make_unique<TReadDataActor>(
        TraceSerializer,
        LogTag,
        GetFileSystemId(),
        Config->GetBlockChecksumsInProfileLogEnabled(),
        GetBlockSize(),
        ctx.SelfID,
        args.RequestInfo,
        args.CommitId,
        args.NodeId,
        args.OriginByteRange,
        args.ActualRange(),
        args.Node->Attrs.GetSize(),
        std::move(args.Blocks),
        std::move(args.CompressionInfos),
        std::move(args.Bytes),
        std::move(args.Buffer),
        std::move(args.MixedBlocksRanges),
        ProfileLog,
        std::move(backendInfo),
        std::move(args.ProfileLogRequest),
        Config->GetExternalReadDataPayload());

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleFakeDescribeData(
    const TEvIndexTablet::TEvDescribeDataRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto startCycles = GetCycleCount();

    auto* msg = ev->Get();

    ReportFakeDescribeDataHappened();

    const TByteRange byteRange(
        msg->Record.GetOffset(),
        msg->Record.GetLength(),
        GetBlockSize()
    );

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    constexpr ui64 FakeFileSize = 1_GB;

    NProtoPrivate::TDescribeDataResponse result;
    result.SetFileSize(FakeFileSize);
    result.SetFakeResponse(true);

    constexpr ui64 FakeTabletId = 11111111;
    constexpr ui64 FakeBSGroupId = 2222222;
    constexpr ui32 FakeBlobSize = 256_KB;

    ui64 offset = 1000;
    ui64 commitId = 12345678;
    ui64 uniqueId = 23456789;

    for (int i = 0; i < 4; i++) {
        const TPartialBlobId partialBlobId(commitId, uniqueId);

        auto& piece = *result.AddBlobPieces();
        LogoBlobIDFromLogoBlobID(
            MakeBlobId(FakeTabletId, partialBlobId),
            piece.MutableBlobId());

        piece.SetBSGroupId(FakeBSGroupId);

        NProtoPrivate::TRangeInBlob rangeInBlob;
        rangeInBlob.SetOffset(offset);
        rangeInBlob.SetLength(FakeBlobSize);

        offset += FakeBlobSize;
        commitId++;
        uniqueId++;
    }

    auto response =
        std::make_unique<TEvIndexTablet::TEvDescribeDataResponse>();
    response->Record = std::move(result);

    constexpr ui32 MaxLatencyUs = 100;
    const ui32 latencyUs = ClampVal(
        Config->GetFakeDescribeDataLatencyUs(),
        0u,
        MaxLatencyUs);
    const auto deadlineCycles = NDateTimeHelpers::SumWithSaturation(
        startCycles,
        DurationToCyclesSafe(TDuration::MicroSeconds(latencyUs)));

    // Spin until deadline
    while (GetCycleCount() < deadlineCycles) {}

    CompleteResponse<TEvIndexTablet::TDescribeDataMethod>(
        response->Record,
        requestInfo->CallContext,
        ctx);

    NCloud::Reply(ctx, *requestInfo, std::move(response));

    Metrics->DescribeData.Update(
        1,
        byteRange.Length,
        ctx.Now() - requestInfo->StartedTs);
}

}   // namespace NCloud::NFileStore::NStorage
