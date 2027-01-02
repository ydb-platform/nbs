#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/tablet/actors/tablet_adddata.h>
#include <cloud/filestore/libs/storage/tablet/model/profile_log_events.h>
#include <cloud/filestore/libs/storage/tablet/model/split_range.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <library/cpp/iterator/enumerate.h>

#include <util/generic/cast.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

/**
 * @param range Aligned byte range
 * @returns The vector of sizes of the blobs that the data should be split into.
 */
TVector<ui64> SplitData(ui32 blockSize, ui32 blockGroupSize, TByteRange range)
{
    TVector<ui64> blobSizes;
    blobSizes.reserve(range.AlignedBlockCount() / blockGroupSize + 1);

    SplitRange(
        range.FirstAlignedBlock(),
        range.AlignedBlockCount(),
        blockGroupSize,
        [&](ui32 /*blockOffset*/, ui64 blocksCount)
        { blobSizes.push_back(blocksCount * blockSize); });

    return blobSizes;
}

TByteRange GetFullRange(
    const NProtoPrivate::TGenerateBlobIdsRequest& request,
    ui32 blockSize)
{
    ui64 offset = request.GetOffset();
    ui64 end = request.GetOffset() + request.GetLength();
    for (const auto& part: request.GetUnalignedDataRanges()) {
        offset = Min(offset, part.GetOffset());
        end = Max(end, part.GetOffset() + static_cast<ui64>(part.GetContent().size()));
    }
    return TByteRange(offset, end - offset, blockSize);
}

NProto::TUnconfirmedData BuildUnconfirmedData(
    const NProtoPrivate::TGenerateBlobIdsRequest& generateRequest,
    const NProtoPrivate::TGenerateBlobIdsResponse& generateResponse,
    ui32 blockSize)
{
    NProto::TUnconfirmedData data;

    for (const auto& part: generateRequest.GetUnalignedDataRanges()) {
        *data.AddUnalignedDataRanges() = part;
    }
    const auto range = GetFullRange(generateRequest, blockSize);
    data.SetOffset(range.Offset);
    data.SetLength(range.Length);
    for (const auto& blob: generateResponse.GetBlobs()) {
        Convert(blob.GetBlobId(), *data.AddBlobIds());
    }
    return data;
}

NProto::TError ValidateUnalignedDataRanges(
    const google::protobuf::RepeatedPtrField<NProtoPrivate::TFreshDataRange>&
        ranges,
    ui32 blockSize)
{
    for (const auto& part: ranges) {
        if (part.GetContent().empty()) {
            return MakeError(
                E_ARGUMENT,
                "empty unaligned data part");
        }

        const ui32 blockIndex = part.GetOffset() / blockSize;
        const ui32 lastBlockIndex =
            (part.GetOffset() + part.GetContent().size() - 1) / blockSize;
        if (blockIndex != lastBlockIndex) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << "unaligned part spanning more than one"
                    << " block: " << part.GetOffset() << ":"
                    << part.GetContent().size());
        }
    }

    return {};
}

}   // namespace

class TWriteDataActor;

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::ValidateAddDataRequest(
    TTransactionContext& tx,
    TTxIndexTablet::TAddDataBase& args)
{
    auto* session =
        FindSession(args.ClientId, args.SessionId, args.SessionSeqNo);
    if (!session) {
        args.Error = ErrorInvalidSession(
            args.ClientId,
            args.SessionId,
            args.SessionSeqNo);
        return true;
    }

    if (Config->GetAllowHandlelessIO()) {
        if (args.ExplicitNodeId == InvalidNodeId) {
            args.Error = ErrorInvalidTarget(args.ExplicitNodeId);
            return true;
        }
        args.NodeId = args.ExplicitNodeId;
    } else {
        auto* handle = FindHandle(args.Handle);
        if (!handle || handle->Session != session) {
            args.Error = ErrorInvalidHandle(args.Handle);
            return true;
        }

        if (!HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_WRITE))
        {
            args.Error = ErrorInvalidHandle(args.Handle);
            return true;
        }

        args.NodeId = handle->GetNodeId();
    }
    ui64 commitId = GetCurrentCommitId();

    auto db = CreateIndexTabletDatabase(tx.DB);

    if (!ReadNode(*db, args.NodeId, commitId, args.Node)) {
        return false;
    }

    // TODO: replace VERIFY with a check + critical event
    TABLET_VERIFY(args.Node || Config->GetAllowHandlelessIO());
    if (!args.Node) {
        args.Error = ErrorInvalidTarget(args.NodeId);
        return true;
    }
    if (!HasSpaceLeft(
            args.Node->Attrs.GetSize(),
            args.ByteRange.End(),
            args.Node->Attrs.GetQuotaId()))
    {
        args.Error = ErrorNoSpaceLeft();
        return true;
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_AddData(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TAddData& args)
{
    if (!ValidateAddDataRequest(tx, args)) {
        return false;
    }

    if (HasError(args.Error)) {
        return true;
    }

    for (auto& part: args.UnalignedDataParts) {
        part.NodeId = args.NodeId;
    }

    LOG_TRACE(
        ctx,
        TFileStoreComponents::TABLET,
        "%s AddData tx %lu @%lu %s",
        LogTag.c_str(),
        args.CommitId,
        args.NodeId,
        args.ByteRange.Describe().c_str());

    return true;
}

void TIndexTabletActor::ExecuteTx_AddData(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TAddData& args)
{
    Y_UNUSED(ctx, tx, args);

    // Note: unlike ExecuteTx_WriteData, we do not need to call UpdateNode here,
    // as it is done in AddBlob operation.
}

void TIndexTabletActor::CompleteTx_AddData(
    const TActorContext& ctx,
    TTxIndexTablet::TAddData& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto reply = [&](const TActorContext& ctx, TTxIndexTablet::TAddData& args)
    {
        TABLET_VERIFY(TryReleaseCollectBarrier(args.CommitId));
        TryReleaseCollectBarrier(args.CommitId);

        auto response =
            std::make_unique<TEvIndexTablet::TEvAddDataResponse>(args.Error);
        CompleteResponse<TEvIndexTablet::TAddDataMethod>(
            response->Record,
            args.RequestInfo->CallContext,
            ctx);

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));

        FinalizeProfileLogRequestInfo(
            std::move(args.ProfileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            args.Error,
            ProfileLog);
    };

    if (HasError(args.Error)) {
        reply(ctx, args);
        return;
    }

    TVector<TMergedBlob> blobs;
    SplitRange(
        args.ByteRange.FirstAlignedBlock(),
        args.ByteRange.AlignedBlockCount(),
        GetBlockGroupSize(),
        [&](ui32 blockOffset, ui32 blocksCount)
        {
            TBlock block{
                args.NodeId,
                IntegerCast<ui32>(
                    args.ByteRange.FirstAlignedBlock() + blockOffset),
                // correct CommitId will be assigned later in AddBlobs
                InvalidCommitId,
                InvalidCommitId};
            blobs.emplace_back(
                TPartialBlobId(),   // need to generate BlobId later
                block,
                blocksCount,
                /* data buffer */ TRcBuf());
        });

    if (blobs.empty() || blobs.size() != args.BlobIds.size()) {
        args.Error = MakeError(
            E_ARGUMENT,
            TStringBuilder() << "blobs count mismatch: expected" << blobs.size()
                             << " got " << args.BlobIds.size());
        reply(ctx, args);
        return;
    }

    for (size_t i = 0; i < blobs.size(); ++i) {
        auto& targetBlob = blobs[i];
        auto& srcBlob = args.BlobIds[i];
        targetBlob.BlobId = TPartialBlobId(
            srcBlob.Generation(),
            srcBlob.Step(),
            srcBlob.Channel(),
            srcBlob.BlobSize(),
            srcBlob.Cookie(),
            srcBlob.PartId());
    }

    NProto::TBackendInfo backendInfo;
    BuildBackendInfo(
        *Config,
        *SystemCounters,
        GetFileSystemId(),
        false /* isFastShard */,
        Metrics->CPUUsageRate,
        &backendInfo);

    auto actor = std::make_unique<TAddDataActor>(
        TraceSerializer,
        LogTag,
        GetFileSystemId(),
        ctx.SelfID,
        args.RequestInfo,
        args.CommitId,
        args.NodeId,
        std::move(blobs),
        std::move(args.UnalignedDataParts),
        TWriteRange{args.NodeId, args.ByteRange.End()},
        ProfileLog,
        std::move(backendInfo),
        std::move(args.ProfileLogRequest));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleGenerateBlobIds(
    const TEvIndexTablet::TEvGenerateBlobIdsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto startedTs = ctx.Now();

    auto* msg = ev->Get();

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET,
        "%s %s: %s",
        LogTag.c_str(),
        "GenerateBlobIds",
        ProtoMessagePrinter.ToString(msg->Record).c_str());

    const ui32 blockSize = GetBlockSize();
    const TByteRange range(
        msg->Record.GetOffset(),
        msg->Record.GetLength(),
        blockSize);

    auto replyError = [&] (const NProto::TError& error)
    {
        auto response =
            std::make_unique<TEvIndexTablet::TEvGenerateBlobIdsResponse>(
                error);
        NCloud::Reply(ctx, *ev, std::move(response));
    };

    // It is up to the client to provide an aligned range, but we still verify
    // it and reject the request if it is not aligned.
    if (msg->Record.GetLength() % blockSize != 0 ||
        msg->Record.GetOffset() % blockSize != 0)
    {
        replyError(MakeError(E_ARGUMENT, "unaligned range"));
        return;
    }

    const auto fullRange = GetFullRange(msg->Record, blockSize);

    if (auto error =
            CheckUnconfirmedDataOverlap(msg->Record.GetNodeId(), fullRange);
        HasError(error))
    {
        replyError(error);
        return;
    }

    if (auto error = ForceLoadRangeIfNeeded(msg->Record.GetNodeId(), fullRange);
        HasError(error))
    {
        replyError(error);
        return;
    }

    ui64 commitId = GenerateCommitId();
    if (commitId == InvalidCommitId) {
        return ScheduleRebootTabletOnCommitIdOverflow(ctx, "GenerateBlobIds");
    }

    const bool canUseUnconfirmed =
        msg->Record.GetUnconfirmedFlowRequested() && CanUseUnconfirmedData() &&
        !IsTabletConsideredOverloaded() && !HasError(IsDataOperationAllowed());

    auto validator = [&](const NProtoPrivate::TGenerateBlobIdsRequest& request)
    {
        auto error = ValidateWriteRequest(
            ctx,
            request,
            range,
            !Config->GetAllowHandlelessIO());
        if (HasError(error)) {
            return error;
        }

        if (canUseUnconfirmed) {
            return ValidateUnalignedDataRanges(
                request.GetUnalignedDataRanges(),
                GetBlockSize());
        }

        return NProto::TError{};
    };

    const bool accepted = AcceptRequest<TEvIndexTablet::TGenerateBlobIdsMethod>(
        ev,
        ctx,
        validator);

    if (!accepted) {
        return;
    }

    if (Config->GetMultipleStageRequestThrottlingEnabled() &&
        ThrottleIfNeeded<TEvIndexTablet::TGenerateBlobIdsMethod>(ev, ctx))
    {
        return;
    }

    AcquireCollectBarrier(commitId);

    auto response =
        std::make_unique<TEvIndexTablet::TEvGenerateBlobIdsResponse>();
    ui64 offset = range.Offset;
    const auto blobSizes = SplitData(blockSize, GetBlockGroupSize(), range);
    for (auto [blobIndex, length]: Enumerate(blobSizes)) {
        TPartialBlobId partialBlobId;
        // TODO(debnatkh): better selection of channel

        const auto ok =
            GenerateBlobId(commitId, length, blobIndex, &partialBlobId);
        if (!ok) {
            ReassignDataChannelsIfNeeded(ctx);

            TABLET_VERIFY(TryReleaseCollectBarrier(commitId));

            auto response =
                std::make_unique<TEvIndexTablet::TEvGenerateBlobIdsResponse>(
                    MakeError(E_FS_OUT_OF_SPACE, "failed to generate blobId"));

            NCloud::Reply(ctx, *ev, std::move(response));
            return;
        }
        auto generatedBlob = response->Record.MutableBlobs()->Add();
        LogoBlobIDFromLogoBlobID(
            MakeBlobId(TabletID(), partialBlobId),
            generatedBlob->MutableBlobId());
        generatedBlob->SetOffset(offset);
        generatedBlob->SetBSGroupId(Info()->GroupFor(
            partialBlobId.Channel(),
            partialBlobId.Generation()));
        offset += length;
    }

    if (canUseUnconfirmed) {
        // If the client never confirms or cancels the operation, delete
        // unconfirmed data and release the collect barrier eventually.
        ctx.Schedule(
            Config->GetGenerateBlobIdsReleaseCollectBarrierTimeout(),
            new TEvIndexTabletPrivate::TEvCancelUnconfirmedData(commitId));
    } else {
        // We schedule this event for the case if the client does not call
        // AddData. Thus we ensure that the collect barrier will be released
        // eventually.
        ctx.Schedule(
            Config->GetGenerateBlobIdsReleaseCollectBarrierTimeout(),
            new TEvIndexTabletPrivate::TEvReleaseCollectBarrier(commitId, 1));
    }

    response->Record.SetCommitId(commitId);

    response->Record.SetUnconfirmedFlowEnabled(canUseUnconfirmed);

    CompleteResponse<TEvIndexTablet::TGenerateBlobIdsMethod>(
        response->Record,
        msg->CallContext,
        ctx);

    NProto::TUnconfirmedData unconfirmedData;
    if (canUseUnconfirmed) {
        unconfirmedData = BuildUnconfirmedData(
            msg->Record,
            response->Record,
            blockSize);
    }

    ui64 generateBlobIdsBytes = msg->Record.GetLength();
    if (canUseUnconfirmed) {
        for (const auto& part: msg->Record.GetUnalignedDataRanges()) {
            generateBlobIdsBytes += part.GetContent().size();
        }
    }
    Metrics->GenerateBlobIds.Update(
        1,
        generateBlobIdsBytes,
        ctx.Now() - startedTs);

    NCloud::Reply(ctx, *ev, std::move(response));

    if (canUseUnconfirmed) {
        const TByteRange byteRange(
            unconfirmedData.GetOffset(),
            unconfirmedData.GetLength(),
            GetBlockSize());

        TABLET_VERIFY(UnconfirmedDataInProgressEmplace(
            commitId,
            TTrackedUnconfirmedData{
                .Data = std::move(unconfirmedData),
                .SessionId = GetSessionId(msg->Record),
                .PipeServerId = ev->Recipient}));

        NProto::TProfileLogRequestInfo profileLogRequest;
        InitTabletProfileLogRequestInfo(
            profileLogRequest,
            EFileStoreSystemRequest::AddDataUnconfirmed,
            ctx.Now());

        AddRange(
            msg->Record.GetNodeId(),
            msg->Record.GetHandle(),
            byteRange.Offset,
            byteRange.Length,
            profileLogRequest);
        profileLogRequest.SetCommitId(commitId);

        auto requestInfo = CreateRequestInfo(
            SelfId(),
            commitId,
            MakeIntrusive<TCallContext>());
        requestInfo->StartedTs = ctx.Now();

        // TODO (#5404) Use batching instead of single Tx
        ExecuteTx<TAddDataUnconfirmed>(
            ctx,
            std::move(requestInfo),
            msg->Record,
            commitId,
            byteRange,
            std::move(profileLogRequest));
    }
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleAddData(
    const TEvIndexTablet::TEvAddDataRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    NProto::TProfileLogRequestInfo profileLogRequest;
    InitTabletProfileLogRequestInfo(
        profileLogRequest,
        EFileStoreRequest::AddData,
        msg->Record,
        ctx.Now(),
        BehaveAsShard(msg->Record.GetHeaders()));

    auto replyError = [&] (const NProto::TError& error)
    {
        FILESTORE_TRACK(
            ResponseSent_Tablet,
            msg->CallContext,
            "AddData");

        auto response =
            std::make_unique<TEvIndexTablet::TEvAddDataResponse>(error);
        NCloud::Reply(ctx, *ev, std::move(response));

        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            error,
            ProfileLog);
    };

    const TByteRange range(
        msg->Record.GetOffset(),
        msg->Record.GetLength(),
        GetBlockSize());

    if (auto error =
            CheckUnconfirmedDataOverlap(msg->Record.GetNodeId(), range);
        HasError(error))
    {
        replyError(error);
        return;
    }

    if (auto error = ForceLoadRangeIfNeeded(msg->Record.GetNodeId(), range);
        HasError(error))
    {
        replyError(error);
        return;
    }

    auto commitId = msg->Record.GetCommitId();
    if (!IsCollectBarrierAcquired(commitId)) {
        // The client has sent the AddData request too late, after
        // the lease has expired.
        replyError(MakeError(E_REJECTED, "collect barrier expired"));
        return;
    }
    // We acquire the collect barrier for the second time in order to prolong
    // the already acquired lease
    AcquireCollectBarrier(commitId);

    bool dispatched = false;
    Y_DEFER
    {
        // Until the tx is started, it is this method's responsibility to
        // release the collect barrier
        if (!dispatched) {
            TABLET_VERIFY(TryReleaseCollectBarrier(commitId));
            // The second one is used to release the barrier, acquired in
            // GenerateBlobIds method. Though it will be eventually released
            // upon lease expiration, it is better to release it as soon as
            // possible.
            TryReleaseCollectBarrier(commitId);
        }
    };

    auto validator = [&](const NProtoPrivate::TAddDataRequest& request)
    {
        return ValidateWriteRequest(
            ctx,
            request,
            range,
            !Config->GetAllowHandlelessIO());
    };

    if (!AcceptRequest<TEvIndexTablet::TAddDataMethod>(ev, ctx, validator)) {
        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            MakeError(E_REJECTED, "not accepted"),
            ProfileLog);
        return;
    }

    auto requestInfo =
        CreateRequestInfo(ev->Sender, ev->Cookie, msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    TVector<NKikimr::TLogoBlobID> blobIds;
    for (const auto& blobId: msg->Record.GetBlobIds()) {
        blobIds.push_back(LogoBlobIDFromLogoBlobID(blobId));
    }

    if (blobIds.empty()) {
        replyError(MakeError(
            E_ARGUMENT,
            "empty list of blobs given in AddData request"));
        return;
    }

    auto unalignedError = ValidateUnalignedDataRanges(
        msg->Record.GetUnalignedDataRanges(),
        GetBlockSize());
    if (HasError(unalignedError)) {
        replyError(unalignedError);
        return;
    }

    TVector<TBlockBytesMeta> unalignedDataParts;
    for (auto& part: *msg->Record.MutableUnalignedDataRanges()) {
        const ui32 blockIndex = part.GetOffset() / GetBlockSize();
        const ui32 offsetInBlock =
            part.GetOffset() - static_cast<ui64>(blockIndex) * GetBlockSize();

        unalignedDataParts.push_back({
            0, // NodeId is not known at this point
            blockIndex,
            offsetInBlock,
            std::move(*part.MutableContent())});
    }

    auto unalignedMsg = [&] () {
        TStringBuilder sb;
        for (auto& part: unalignedDataParts) {
            if (sb.size()) {
                sb << ", ";
            }

            sb << part.BlockIndex
                << ":" << part.OffsetInBlock
                << ":" << part.Data.size();
        }
        return sb;
    };

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET,
        "%s %s: blobId: %s,... (total: %lu), unaligned: %s",
        LogTag.c_str(),
        "AddData",
        blobIds[0].ToString().c_str(),
        blobIds.size(),
        unalignedMsg().c_str());

    ProcessStorageStatusFlags(ctx, msg->Record.GetBlobIds(), msg->Record);

    AddInFlightRequest<TEvIndexTablet::TAddDataMethod>(*requestInfo);

    ExecuteTx<TAddData>(
        ctx,
        std::move(requestInfo),
        msg->Record,
        range,
        std::move(blobIds),
        std::move(unalignedDataParts),
        msg->Record.GetCommitId(),
        std::move(profileLogRequest));
    dispatched = true;
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleAddDataCompleted(
    const TEvIndexTabletPrivate::TEvAddDataCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->Error)) {
        LOG_ERROR(
            ctx,
            TFileStoreComponents::TABLET,
            "%s AddData failed: %s",
            LogTag.c_str(),
            FormatError(msg->Error).Quote().c_str());
    } else {
        Metrics->AddData.Update(msg->Count, msg->Size, msg->Time);

        const bool accessUpdated = UpdateAccessStats(
            msg->NodeId,
            NProto::E_REGULAR_NODE,
            ctx.Now());
        const bool latencyUpdated = UpdateLatencyStats(
            msg->NodeId,
            NProto::E_REGULAR_NODE,
            EFileStoreRequest::AddData,
            ctx.Now(),
            msg->Time);

        if (!accessUpdated || !latencyUpdated) {
            ReportDiagnosticStatsInsertFailed();
        }

        if (msg->IsOverloaded) {
            Metrics->OverloadedCount.fetch_add(1, std::memory_order_relaxed);
        }
    }

    // We try to release commit barrier twice: once for the lock
    // acquired by the GenerateBlob request and once for the lock
    // acquired by the AddData request. Though, the first lock is
    // scheduled to be released, it is better to release it as early
    // as possible.
    TABLET_VERIFY(TryReleaseCollectBarrier(msg->CommitId));
    TryReleaseCollectBarrier(msg->CommitId);

    WorkerActors.erase(ev->Sender);
    EnqueueBlobIndexOpIfNeeded(ctx);
}

}   // namespace NCloud::NFileStore::NStorage
