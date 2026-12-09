#include "service_actor.h"

#include "protobuf_utils.h"
#include "rope_utils.h"
#include "verify.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/service/context.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/core/blob_id.h>
#include <cloud/filestore/libs/storage/core/compressed_blob_read.h>
#include <cloud/filestore/libs/storage/core/probes.h>
#include <cloud/filestore/libs/storage/core/rdma_request.h>
#include <cloud/filestore/libs/storage/model/block_buffer.h>
#include <cloud/filestore/libs/storage/tablet/model/sparse_segment.h>

#include <cloud/storage/core/libs/common/byte_range.h>
#include <cloud/storage/core/libs/compression/blob_compression.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>

#include <contrib/libs/protobuf/src/google/protobuf/io/coded_stream.h>
#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/event_local.h>

#include <algorithm>
#include <memory>
#include <optional>

namespace NCloud::NFileStore::NStorage {

LWTRACE_USING(FILESTORE_STORAGE_PROVIDER);

using namespace NActors;

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The largest expected size of a response header to a read sent over RDMA
constexpr size_t MaxRdmaResponseHeaderBytes = 512;

// The expected ratio of the described data to its metadata
constexpr size_t DataToMetadataRatio = 32;

////////////////////////////////////////////////////////////////////////////////

bool IsTwoStageReadEnabled(const NProto::TFileStore& fs)
{
    const auto isHdd = fs.GetStorageMediaKind() == NProto::STORAGE_MEDIA_HYBRID
        || fs.GetStorageMediaKind() == NProto::STORAGE_MEDIA_HDD;
    const auto disabledAsHdd = isHdd &&
        fs.GetFeatures().GetTwoStageReadDisabledForHDD();
    return !disabledAsHdd && fs.GetFeatures().GetTwoStageReadEnabled();
}

////////////////////////////////////////////////////////////////////////////////

struct TReadRequestContext
{
    // Original request
    NProto::TReadDataRequest ReadRequest;

    // Filesystem-specific params
    const TString LogTag;
    const ui32 BlockSize = 0;
    const bool ReadBlobDisabled = false;

    IRequestStatsPtr RequestStats;
    const NActors::TActorId Sender;
    const ui64 Cookie = 0;
    TCallContextPtr CallContext; // invalid after Bootstrap()
    TChecksumCalcInfo ChecksumCalcInfo; // invalid after Bootstrap()
    const TInstant StartTime;
    const ui64 RequestCookie = 0;
    TString ClientId; // invalid after Bootstrap()
    TShardStatePtr ShardState;
    const NCloud::NProto::EStorageMediaKind MediaKind;
    const bool UseTwoStageRead = false;
    const bool UseCustomReadDataResponseParser = false;
    const bool ZeroCopyReadEnabled = false;

    // The tablet returns the data of ReadData as a payload, which is not
    // supported over direct tablet RDMA.
    const bool ExternalReadDataPayload;

    // Empty if the tablet requests are to be sent through IndexTabletProxy.
    const NCloud::NStorage::NRdma::IClientEndpointPtr RdmaEndpoint;

    TReadRequestContext(
        NProto::TReadDataRequest readRequest,
        TString logTag,
        ui32 blockSize,
        bool readBlobDisabled,
        IRequestStatsPtr requestStats,
        NActors::TActorId sender,
        ui64 cookie,
        TCallContextPtr callContext,
        TChecksumCalcInfo checksumCalcInfo,
        TInstant startTime,
        ui64 requestCookie,
        TString clientId,
        TShardStatePtr shardState,
        NCloud::NProto::EStorageMediaKind mediaKind,
        bool useTwoStageRead,
        bool useCustomReadDataResponseParser,
        bool zeroCopyReadEnabled,
        bool externalReadDataPayload,
        NCloud::NStorage::NRdma::IClientEndpointPtr rdmaEndpoint)
        : ReadRequest(std::move(readRequest))
        , LogTag(std::move(logTag))
        , BlockSize(blockSize)
        , ReadBlobDisabled(readBlobDisabled)
        , RequestStats(std::move(requestStats))
        , Sender(sender)
        , Cookie(cookie)
        , CallContext(std::move(callContext))
        , ChecksumCalcInfo(std::move(checksumCalcInfo))
        , StartTime(startTime)
        , RequestCookie(requestCookie)
        , ClientId(std::move(clientId))
        , ShardState(std::move(shardState))
        , MediaKind(mediaKind)
        , UseTwoStageRead(useTwoStageRead)
        , UseCustomReadDataResponseParser(useCustomReadDataResponseParser)
        , ZeroCopyReadEnabled(zeroCopyReadEnabled)
        , ExternalReadDataPayload(externalReadDataPayload)
        , RdmaEndpoint(std::move(rdmaEndpoint))
    {}
};

////////////////////////////////////////////////////////////////////////////////

struct TEvStartReadData final
    : public TEventLocal<TEvStartReadData, TEvServicePrivate::EvStartReadData>
{
    TReadRequestContext RequestContext;

    TEvStartReadData(TReadRequestContext&& context)
        : RequestContext(std::move(context))
    {}
};

////////////////////////////////////////////////////////////////////////////////

class TReadDataActor final: public TActorBootstrapped<TReadDataActor>
{
private:
    struct TRequestState
    {
        TReadRequestContext RequestContext;

        // Response data
        const TByteRange OriginByteRange;
        const TByteRange AlignedByteRange;
        std::unique_ptr<TString> BlockBuffer;
        TRope TargetBuffers;
        NProtoPrivate::TDescribeDataResponse DescribeResponse;
        // by index of a blob piece, empty if not compressed
        TVector<TCompressedBlobReadPlan> CompressedReadPlans;
        ui32 RemainingBlobsToRead = 0;
        bool ReadDataFallbackEnabled = false;
        TSparseSegment ZeroIntervals;

        // Stats for reporting
        TInFlightRequest* MainInFlightRequest = nullptr;
        std::optional<TInFlightRequest> InFlightRequest;

        explicit TRequestState(TReadRequestContext params);
    };

    const IProfileLogPtr ProfileLog;
    const ITraceSerializerPtr TraceSerializer;
    // holding this IntrusivePtr to guarantee that MainInFlightRequest is not
    // deallocated
    const TInFlightRequestStoragePtr InFlightRequests;
    // Empty for one-shot actors and when shutting down.
    TActorId ServiceActorId;

    // Unique request epoch number. Preserved across resets and used
    // to filter out delayed tablet and blob storage responses
    // when using preallocated actors.
    ui32 RequestGeneration = 0;
    std::optional<TRequestState> RequestState;

public:
    TReadDataActor(
        IProfileLogPtr profileLog,
        ITraceSerializerPtr traceSerializer,
        TInFlightRequestStoragePtr inFlightRequests,
        TActorId serviceActorId);

    void Initialize(TReadRequestContext params);

    void Bootstrap(const TActorContext& ctx);

private:
    void StartRequest(const TActorContext& ctx);

    STFUNC(StateIdle);
    STFUNC(StateWork);

    TRequestState& GetState();

    void HandleStartReadData(
        const TEvStartReadData::TPtr& ev,
        const TActorContext& ctx);

    void DescribeData(const TActorContext& ctx);

    void HandleDescribeDataResponse(
        const TEvIndexTablet::TEvDescribeDataResponse::TPtr& ev,
        const TActorContext& ctx);

    NProto::TError PlanCompressedBlobReads();

    void ReadBlobsIfNeeded(const TActorContext& ctx);

    void HandleReadBlobResponse(
        const TEvBlobStorage::TEvGetResult::TPtr& ev,
        const TActorContext& ctx);

    NProto::TError ReadCompressedBlobPiece(
        const NProtoPrivate::TBlobPiece& blobPiece,
        const TCompressedBlobReadPlan& plan,
        const TEvBlobStorage::TEvGetResult& response);

    void BlobPieceCompleted(const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReadData(const TActorContext& ctx, const TString& fallbackReason);

    NProto::TError ProcessExternalPayload(
        const TRope& payload,
        NProto::TReadDataResponse& readDataResponse);

    void HandleReadDataResponse(
        const TEvService::TEvReadDataResponse::TPtr& ev,
        const TActorContext& ctx);

    void MoveBufferToIovecsIfNeeded(
        const TActorContext& ctx,
        NProto::TReadDataResponse& response);

    void FillZeroIntervals();

    void SendResponse(
        const TActorContext& ctx,
        std::unique_ptr<TEvService::TEvReadDataResponse> response);
    void ReplyTwoStageAndDie(const TActorContext& ctx);
    void HandleError(const TActorContext& ctx, const NProto::TError& error);
    void ReleaseToPoolOrDie(const TActorContext& ctx);

    static ui64 GetCookie(ui32 requestGeneration, ui32 blobPieceId)
    {
        return (static_cast<ui64>(requestGeneration) << 32U) | blobPieceId;
    }

    static ui32 ExtractRequestGeneration(ui64 cookie)
    {
        return static_cast<ui32>(cookie >> 32U);
    }

    bool ShouldSkipOutdatedResponse(
        ui64 cookie,
        TString responseType,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TReadDataActor::TRequestState::TRequestState(TReadRequestContext context)
    : RequestContext(std::move(context))
    , OriginByteRange(
          RequestContext.ReadRequest.GetOffset(),
          RequestContext.ReadRequest.GetLength(),
          RequestContext.BlockSize)
    , AlignedByteRange(OriginByteRange.AlignedSuperRange())
    , BlockBuffer(std::make_unique<TString>())
    , ZeroIntervals(TDefaultAllocator::Instance(), 0, OriginByteRange.Length)
{}

TReadDataActor::TReadDataActor(
    IProfileLogPtr profileLog,
    ITraceSerializerPtr traceSerializer,
    TInFlightRequestStoragePtr inFlightRequests,
    TActorId serviceActorId)
    : ProfileLog(std::move(profileLog))
    , TraceSerializer(std::move(traceSerializer))
    , InFlightRequests(std::move(inFlightRequests))
    , ServiceActorId(serviceActorId)
{}

void TReadDataActor::Initialize(TReadRequestContext params)
{
    Y_ABORT_UNLESS(!RequestState);
    RequestState.emplace(std::move(params));
}

TReadDataActor::TRequestState& TReadDataActor::GetState()
{
    Y_ABORT_UNLESS(RequestState);
    return *RequestState;
}

void TReadDataActor::Bootstrap(const TActorContext& ctx)
{
    if (RequestState) {
        StartRequest(ctx);
    } else {
        Become(&TThis::StateIdle);
    }
}

void TReadDataActor::HandleStartReadData(
    const TEvStartReadData::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    Initialize(std::move(msg->RequestContext));
    StartRequest(ctx);
}

void TReadDataActor::StartRequest(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    auto& state = GetState();
    ++RequestGeneration;

    if (state.RequestContext.UseTwoStageRead) {
        if (!state.RequestContext.ZeroCopyReadEnabled) {
            // BlockBuffer should not be initialized in constructor, because
            // creating a block buffer leads to memory allocation (and
            // initialization) which is heavy and we would like to execute that
            // on a separate thread (instead of this actor's parent thread)
            state.BlockBuffer->ReserveAndResize(
                state.RequestContext.ReadRequest.GetLength());
            state.TargetBuffers = CreateRope(
                state.BlockBuffer->begin(),
                state.BlockBuffer->size());
        } else {
            state.TargetBuffers =
                CreateRope(state.RequestContext.ReadRequest.GetIovecs());
        }
    }

    // Registering InFlightRequest here for the same reason - it's quite
    // expensive so we don't want to do it in TStorageServiceActor
    state.MainInFlightRequest = InFlightRequests->Register(
        state.RequestContext.Sender,
        state.RequestContext.Cookie,
        std::move(state.RequestContext.CallContext),
        state.RequestContext.MediaKind,
        std::move(state.RequestContext.ChecksumCalcInfo),
        state.RequestContext.RequestStats,
        state.RequestContext.StartTime,
        state.RequestContext.RequestCookie);

    InitProfileLogRequestInfo(
        state.MainInFlightRequest->AccessProfileLogRequest(),
        state.RequestContext.ReadRequest);
    state.MainInFlightRequest->AccessProfileLogRequest().SetClientId(
        std::move(state.RequestContext.ClientId));

    if (state.RequestContext.UseTwoStageRead) {
        DescribeData(ctx);
    } else {
        ReadData(ctx, {} /* fallbackReason */);
    }
}

void TReadDataActor::DescribeData(const TActorContext& ctx)
{
    auto& state = GetState();

    FILESTORE_TRACK(
        RequestReceived_ServiceWorker,
        state.MainInFlightRequest->CallContext,
        "DescribeData");

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "%s executing DescribeData for node: %lu, "
        "handle: %lu, offset: %lu, length: %lu",
        state.RequestContext.LogTag.c_str(),
        state.RequestContext.ReadRequest.GetNodeId(),
        state.RequestContext.ReadRequest.GetHandle(),
        state.RequestContext.ReadRequest.GetOffset(),
        state.RequestContext.ReadRequest.GetLength());

    auto request = std::make_unique<TEvIndexTablet::TEvDescribeDataRequest>();

    request->Record.MutableHeaders()->CopyFrom(
        state.RequestContext.ReadRequest.GetHeaders());
    request->Record.SetFileSystemId(
        state.RequestContext.ReadRequest.GetFileSystemId());
    request->Record.SetNodeId(state.RequestContext.ReadRequest.GetNodeId());
    request->Record.SetHandle(state.RequestContext.ReadRequest.GetHandle());
    request->Record.SetOffset(state.RequestContext.ReadRequest.GetOffset());
    request->Record.SetLength(state.RequestContext.ReadRequest.GetLength());

    auto describeCallContext = MakeIntrusive<TCallContext>(
        state.MainInFlightRequest->CallContext->FileSystemId,
        state.MainInFlightRequest->CallContext->RequestId);
    describeCallContext->SetRequestStartedCycles(GetCycleCount());
    describeCallContext->RequestType = EFileStoreRequest::DescribeData;
    if (!state.MainInFlightRequest->CallContext->LWOrbit.Fork(
            describeCallContext->LWOrbit))
    {
        FILESTORE_TRACK(
            ForkFailed,
            state.MainInFlightRequest->CallContext,
            GetFileStoreRequestName(EFileStoreRequest::DescribeData));
    }
    state.InFlightRequest.emplace(
        state.RequestContext.Sender,
        state.RequestContext.Cookie,
        std::move(describeCallContext),
        ProfileLog,
        state.RequestContext.MediaKind,
        state.RequestContext.RequestStats);
    request->CallContext = state.InFlightRequest->CallContext;

    state.InFlightRequest->Start(ctx.Now());
    InitProfileLogRequestInfo(
        state.InFlightRequest->AccessProfileLogRequest(),
        request->Record);
    TraceSerializer->BuildTraceRequest(
        *request->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        state.MainInFlightRequest->CallContext->LWOrbit);

    // "length" is a buffer for the case when the data comes in the fresh data
    // ranges of the response. length/32 - buffer for metadata
    const ui64 length = request->Record.GetLength();
    const ui64 maxResponseBytes =
        length + length / DataToMetadataRatio + MaxRdmaResponseHeaderBytes;

    SendTabletRequest<TEvIndexTablet::TDescribeDataMethod>(
        ctx,
        state.RequestContext.RdmaEndpoint,
        false /* skipRdma */,
        std::move(request),
        GetCookie(RequestGeneration, 0),
        maxResponseBytes);
}

////////////////////////////////////////////////////////////////////////////////

TString DescribeResponseDebugString(
    NProtoPrivate::TDescribeDataResponse response)
{
    // we need to clear user data first
    for (auto& freshRange: *response.MutableFreshDataRanges()) {
        freshRange.SetContent(
            Sprintf("Content size: %lu", freshRange.GetContent().size()));
    }

    return response.DebugString();
}

////////////////////////////////////////////////////////////////////////////////

void ApplyFreshDataRange(
    const TActorContext& ctx,
    const NProtoPrivate::TFreshDataRange& sourceFreshData,
    TRope& targetBuffer,
    TByteRange targetByteRange,
    ui32 blockSize,
    ui64 offset,
    ui64 length,
    const NProtoPrivate::TDescribeDataResponse& describeResponse,
    TSparseSegment& zeroIntervals)
{
    if (sourceFreshData.GetContent().empty()) {
        return;
    }
    TByteRange sourceByteRange(
        sourceFreshData.GetOffset(),
        sourceFreshData.GetContent().size(),
        blockSize);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "common byte range found: source: %s, target: %s, original request: "
        "[%lu, %lu), response: %s",
        sourceByteRange.Describe().c_str(),
        targetByteRange.Describe().c_str(),
        offset,
        length,
        DescribeResponseDebugString(describeResponse).Quote().c_str());

    auto commonRange = sourceByteRange.Intersect(targetByteRange);

    if (commonRange.Length == 0) {
        LOG_WARN(
            ctx,
            TFileStoreComponents::SERVICE,
            "common range is empty: source: %s, target: %s",
            sourceByteRange.Describe().c_str(),
            targetByteRange.Describe().c_str());
        return;
    }

    const ui64 relOffset = commonRange.Offset - targetByteRange.Offset;
    TRopeUtils::Memcpy(
        targetBuffer.Begin() + relOffset,
        sourceFreshData.GetContent().data() +
            (commonRange.Offset - sourceByteRange.Offset),
        commonRange.Length);
    zeroIntervals.PunchHole(relOffset, relOffset + commonRange.Length);
}

////////////////////////////////////////////////////////////////////////////////

bool TReadDataActor::ShouldSkipOutdatedResponse(
    ui64 cookie,
    TString responseType,
    const TActorContext& ctx)
{
    auto& state = GetState();
    if (cookie != RequestGeneration) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "%s unexpected %s cookie: expected=%lu; "
            "actual=%lu",
            state.RequestContext.LogTag.c_str(),
            responseType.c_str(),
            RequestGeneration,
            cookie);
        return true;
    }
    return false;
}

void TReadDataActor::HandleDescribeDataResponse(
    const TEvIndexTablet::TEvDescribeDataResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (ShouldSkipOutdatedResponse(
            ExtractRequestGeneration(ev->Cookie),
            "DescribeDataResponse",
            ctx))
    {
        return;
    }

    auto& state = GetState();
    const auto& LogTag = state.RequestContext.LogTag;

    auto* msg = ev->Get();
    const auto& error = msg->GetError();

    SERVICE_VERIFY(state.InFlightRequest);

    state.MainInFlightRequest->CallContext->LWOrbit.Join(
        state.InFlightRequest->CallContext->LWOrbit);
    FinalizeProfileLogRequestInfo(
        state.InFlightRequest->AccessProfileLogRequest(),
        msg->Record);
    state.InFlightRequest->Complete(ctx.Now(), error);

    if (HasError(error)) {
        HandleError(ctx, error);
        return;
    }

    const auto& backendInfo = msg->Record.GetHeaders().GetBackendInfo();
    state.RequestContext.ShardState->SetIsOverloaded(
        backendInfo.GetIsOverloaded());

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "%s DescribeData succeeded %lu freshdata + %lu blobpieces"
        ", backend-info: %s",
        state.RequestContext.LogTag.c_str(),
        msg->Record.FreshDataRangesSize(),
        msg->Record.BlobPiecesSize(),
        backendInfo.ShortUtf8DebugString().Quote().c_str());

    state.DescribeResponse.CopyFrom(msg->Record);
    ReadBlobsIfNeeded(ctx);
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError TReadDataActor::PlanCompressedBlobReads()
{
    auto& state = GetState();
    auto& blobPieces = *state.DescribeResponse.MutableBlobPieces();

    for (int i = 0; i < blobPieces.size(); ++i) {
        auto& blobPiece = blobPieces[i];
        if (!blobPiece.HasCompressionInfo()) {
            continue;
        }

        // the tablet returns the ranges in the order of the file offsets
        auto& ranges = *blobPiece.MutableRanges();
        std::sort(
            ranges.pointer_begin(),
            ranges.pointer_end(),
            [] (const auto* l, const auto* r) {
                return l->GetBlobOffset() < r->GetBlobOffset();
            });

        TVector<TBlobRange> blobRanges(Reserve(ranges.size()));
        for (const auto& range: ranges) {
            blobRanges.push_back({range.GetBlobOffset(), range.GetLength()});
        }

        const auto blobId = LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId());
        auto plan = PlanCompressedBlobRead(
            blobPiece.GetCompressionInfo(),
            blobId.BlobSize(),
            state.RequestContext.BlockSize,
            std::move(blobRanges));
        if (HasError(plan)) {
            return MakeError(
                plan.GetError().GetCode(),
                TStringBuilder() << "blob " << blobId << ": "
                    << plan.GetError().GetMessage());
        }

        state.CompressedReadPlans.resize(blobPieces.size());
        state.CompressedReadPlans[i] = plan.ExtractResult();
    }

    return {};
}

void TReadDataActor::ReadBlobsIfNeeded(const TActorContext& ctx)
{
    auto& state = GetState();

    if (state.DescribeResponse.GetFakeResponse() ||
        state.RequestContext.ReadBlobDisabled)
    {
        if (state.RequestContext.ReadBlobDisabled) {
            ReportFakeBlobWasRead();
            ReplyTwoStageAndDie(ctx);
            return;
        }

        ReportUnexpectedFakeDescribeDataResponse(state.RequestContext.LogTag);

        // It is better to hang IO, otherwise, returning a fatal error or
        // success could leave the filesystem in a broken or corrupted state
        auto error = MakeError(
            E_REJECTED,
            "misconfiguration: fake DescribeData received when "
            "ReadBlobDisabled=false");
        HandleError(ctx, std::move(error));
        return;
    }

    state.RemainingBlobsToRead = state.DescribeResponse.GetBlobPieces().size();
    if (state.RemainingBlobsToRead == 0) {
        ReplyTwoStageAndDie(ctx);
        return;
    }

    if (const auto error = PlanCompressedBlobReads(); HasError(error)) {
        ReadData(ctx, FormatError(error));
        return;
    }

    FILESTORE_TRACK(
        RequestReceived_ServiceWorker,
        state.MainInFlightRequest->CallContext,
        "ReadBlobs");

    auto readBlobCallContext = MakeIntrusive<TCallContext>(
        state.MainInFlightRequest->CallContext->FileSystemId,
        state.MainInFlightRequest->CallContext->RequestId);
    readBlobCallContext->SetRequestStartedCycles(GetCycleCount());
    readBlobCallContext->RequestType = EFileStoreRequest::ReadBlob;
    ui32 blobPieceId = 0;

    state.InFlightRequest.emplace(
        state.RequestContext.Sender,
        state.RequestContext.Cookie,
        std::move(readBlobCallContext),
        ProfileLog,
        state.RequestContext.MediaKind,
        state.RequestContext.RequestStats);
    state.InFlightRequest->Start(ctx.Now());

    for (const auto& blobPiece: state.DescribeResponse.GetBlobPieces()) {
        NKikimr::TLogoBlobID blobId =
            LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId());
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "Processing blob piece: %s, size: %lu",
            blobPiece.DebugString().Quote().c_str(),
            blobId.BlobSize());
        NKikimr::TActorId proxy =
            MakeBlobStorageProxyID(blobPiece.GetBSGroupId());
        using TEvGetQuery = TEvBlobStorage::TEvGet::TQuery;
        TGetQueries queries;
        if (blobPiece.HasCompressionInfo()) {
            queries = MakeGetQueries(
                state.CompressedReadPlans[blobPieceId],
                blobId);
        } else {
            queries.Size = blobPiece.RangesSize();
            queries.Items.Reset(new TEvGetQuery[queries.Size]);
            for (size_t i = 0; i < blobPiece.RangesSize(); ++i) {
                LOG_DEBUG(
                    ctx,
                    TFileStoreComponents::SERVICE,
                    "Adding query for blobId: %s, offset: %lu, length: %lu, "
                    "blobsize: %lu",
                    blobId.ToString().c_str(),
                    blobPiece.GetRanges(i).GetBlobOffset(),
                    blobPiece.GetRanges(i).GetLength(),
                    blobId.BlobSize());
                queries.Items[i].Set(
                    blobId,
                    blobPiece.GetRanges(i).GetBlobOffset(),
                    blobPiece.GetRanges(i).GetLength());
            }
        }
        auto request = std::make_unique<TEvBlobStorage::TEvGet>(
            queries.Items,
            queries.Size,
            TInstant::Max(),
            NKikimrBlobStorage::FastRead);

        if (!state.MainInFlightRequest->CallContext->LWOrbit.Fork(
                request->Orbit))
        {
            FILESTORE_TRACK(
                ForkFailed,
                state.MainInFlightRequest->CallContext,
                "TEvBlobStorage::TEvGet");
        }

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "Sending ReadBlob request, size: %lu, blobId: %s",
            queries.Size,
            blobId.ToString().c_str());

        SendToBSProxy(
            ctx,
            proxy,
            request.release(),
            GetCookie(RequestGeneration, blobPieceId++));
    }
}

void TReadDataActor::HandleReadBlobResponse(
    const TEvBlobStorage::TEvGetResult::TPtr& ev,
    const TActorContext& ctx)
{
    if (ShouldSkipOutdatedResponse(
            ExtractRequestGeneration(ev->Cookie),
            "ReadBlobResponse",
            ctx))
    {
        return;
    }

    const ui32 blobPieceId = static_cast<ui32>(ev->Cookie);
    auto& state = GetState();
    const auto& LogTag = state.RequestContext.LogTag;

    if (state.ReadDataFallbackEnabled) {
        // we don't need this response anymore

        return;
    }

    const auto* msg = ev->Get();
    state.MainInFlightRequest->CallContext->LWOrbit.Join(msg->Orbit);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "%s ReadBlobResponse count: %lu, status: %lu, cookie: %lu",
        state.RequestContext.LogTag.c_str(),
        msg->ResponseSz,
        (ui64)(msg->Status),
        ev->Cookie);

    if (msg->Status != NKikimrProto::OK) {
        LOG_WARN(
            ctx,
            TFileStoreComponents::SERVICE,
            "%s TEvBlobStorage::TEvGet failed: response: %s, group: %lu",
            state.RequestContext.LogTag.c_str(),
            msg->Print(false).c_str(),
            blobPieceId < state.DescribeResponse.BlobPiecesSize()
                ? state.DescribeResponse.GetBlobPieces(blobPieceId)
                      .GetBSGroupId()
                : 0);

        const NProto::TError error(
            MakeError(MAKE_KIKIMR_ERROR(msg->Status), msg->ErrorReason));

        state.InFlightRequest->Complete(ctx.Now(), error);

        const auto errorReason = FormatError(error);
        ReadData(ctx, errorReason);
        return;
    }

    SERVICE_VERIFY(blobPieceId < state.DescribeResponse.BlobPiecesSize());
    const auto& blobPiece = state.DescribeResponse.GetBlobPieces(blobPieceId);

    if (blobPiece.HasCompressionInfo()) {
        const auto error = ReadCompressedBlobPiece(
            blobPiece,
            state.CompressedReadPlans[blobPieceId],
            *msg);
        if (HasError(error)) {
            state.InFlightRequest->Complete(ctx.Now(), error);
            ReadData(ctx, FormatError(error));
            return;
        }

        BlobPieceCompleted(ctx);
        return;
    }

    for (size_t i = 0; i < msg->ResponseSz; ++i) {
        SERVICE_VERIFY(i < blobPiece.RangesSize());

        const auto& blobRange = blobPiece.GetRanges(i);
        const auto& response = msg->Responses[i];
        if (response.Status != NKikimrProto::OK) {
            LOG_WARN(
                ctx,
                TFileStoreComponents::SERVICE,
                "%s TEvBlobStorage::TEvGet query failed:"
                " status %s, response %s",
                state.RequestContext.LogTag.c_str(),
                NKikimrProto::EReplyStatus_Name(response.Status).c_str(),
                msg->Print(false).c_str());

            const auto error =
                MakeError(MAKE_KIKIMR_ERROR(response.Status), "read error");
            state.InFlightRequest->Complete(ctx.Now(), error);
            ReadData(ctx, FormatError(error));
            return;
        }

        const auto blobId = LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId());

        STORAGE_CHECK_PRECONDITION(response.Id == blobId);
        STORAGE_CHECK_PRECONDITION(!response.Buffer.empty());
        if (response.Id != blobId || response.Buffer.empty()) {
            const auto error = FormatError(MakeError(
                E_FAIL,
                Sprintf(
                    "invalid response received: "
                    "expected blobId: %s, response blobId: %s, buffer size: "
                    "%lu",
                    blobId.ToString().c_str(),
                    response.Id.ToString().c_str(),
                    response.Buffer.size())));
            LOG_WARN(
                ctx,
                TFileStoreComponents::SERVICE,
                "%s ReadBlob error: %s",
                state.RequestContext.LogTag.c_str(),
                error.c_str());
            state.InFlightRequest->Complete(
                ctx.Now(),
                MakeError(E_FAIL, error));
            ReadData(ctx, error);

            return;
        }

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "ReadBlobResponse: blobId: %s, offset: %lu, length: %lu, size: "
            "%lu, target: %s",
            blobPiece.GetBlobId().DebugString().Quote().c_str(),
            blobRange.GetBlobOffset(),
            blobRange.GetLength(),
            response.Buffer.size(),
            state.AlignedByteRange.Describe().c_str());
        Y_ABORT_UNLESS(
            blobRange.GetLength() == response.Buffer.size(),
            "Blob range length mismatch: all requested ranges: %s, response: "
            "#%lu, size is %lu",
            state.DescribeResponse.DebugString().Quote().c_str(),
            i,
            response.Buffer.size());
        SERVICE_VERIFY(blobRange.GetOffset() >= state.AlignedByteRange.Offset);

        const auto blobByteRange = TByteRange{
            blobRange.GetOffset(),
            blobRange.GetLength(),
            state.RequestContext.BlockSize};
        const auto commonRange = state.OriginByteRange.Intersect(blobByteRange);
        if (commonRange.Length != 0) {
            const auto relOffset =
                commonRange.Offset - state.OriginByteRange.Offset;
            auto dataIter = response.Buffer.begin();
            dataIter += commonRange.Offset - blobByteRange.Offset;
            TRopeUtils::Memcpy(
                state.TargetBuffers.Begin() + relOffset,
                dataIter,
                commonRange.Length);
            state.ZeroIntervals.PunchHole(
                relOffset,
                relOffset + commonRange.Length);
        } else {
            LOG_WARN(
                ctx,
                TFileStoreComponents::SERVICE,
                "common range is empty: origin range: %s, blob range: %s",
                state.OriginByteRange.Describe().c_str(),
                blobByteRange.Describe().c_str());
        }
    }

    BlobPieceCompleted(ctx);
}

NProto::TError TReadDataActor::ReadCompressedBlobPiece(
    const NProtoPrivate::TBlobPiece& blobPiece,
    const TCompressedBlobReadPlan& plan,
    const TEvBlobStorage::TEvGetResult& response)
{
    auto& state = GetState();

    const auto data = ExtractStoredSpans(
        plan,
        LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId()),
        response);
    if (HasError(data)) {
        return data.GetError();
    }

    return ReadRangesFromChunks(
        plan.Layout,
        data.GetResult(),
        plan.Ranges,
        [&] (size_t i, ui64 offset, TStringBuf piece) {
            const TByteRange pieceByteRange(
                blobPiece.GetRanges(i).GetOffset() + offset,
                piece.size(),
                state.RequestContext.BlockSize);
            const auto commonRange =
                state.OriginByteRange.Intersect(pieceByteRange);
            if (!commonRange.Length) {
                return;
            }

            const auto relOffset =
                commonRange.Offset - state.OriginByteRange.Offset;
            TRopeUtils::Memcpy(
                state.TargetBuffers.Begin() + relOffset,
                piece.data() + (commonRange.Offset - pieceByteRange.Offset),
                commonRange.Length);
            state.ZeroIntervals.PunchHole(
                relOffset,
                relOffset + commonRange.Length);
        });
}

void TReadDataActor::BlobPieceCompleted(const TActorContext& ctx)
{
    auto& state = GetState();

    --state.RemainingBlobsToRead;
    if (state.RemainingBlobsToRead == 0) {
        state.InFlightRequest->Complete(ctx.Now(), {});

        ReplyTwoStageAndDie(ctx);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TReadDataActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    // A poisoned actor must terminate instead of returning to the pool.
    ServiceActorId = {};
    if (!RequestState) {
        Die(ctx);
        return;
    }

    HandleError(ctx, MakeError(E_REJECTED, "request cancelled"));
}

////////////////////////////////////////////////////////////////////////////////

void TReadDataActor::ReadData(
    const TActorContext& ctx,
    const TString& fallbackReason)
{
    auto& state = GetState();

    FILESTORE_TRACK(
        RequestReceived_ServiceWorker,
        state.MainInFlightRequest->CallContext,
        "ReadData");

    state.ReadDataFallbackEnabled = true;

    if (fallbackReason) {
        LOG_WARN(
            ctx,
            TFileStoreComponents::SERVICE,
            "%s falling back to ReadData: "
            "node: %lu, handle: %lu, offset: %lu, length: %lu. Message: %s",
            state.RequestContext.LogTag.c_str(),
            state.RequestContext.ReadRequest.GetNodeId(),
            state.RequestContext.ReadRequest.GetHandle(),
            state.RequestContext.ReadRequest.GetOffset(),
            state.RequestContext.ReadRequest.GetLength(),
            fallbackReason.Quote().c_str());
    }

    auto request = std::make_unique<TEvService::TEvReadDataRequest>();
    request->Record = std::move(state.RequestContext.ReadRequest);
    request->Record.MutableHeaders()->SetThrottlingDisabled(true);
    request->CallContext = state.MainInFlightRequest->CallContext;
    TraceSerializer->BuildTraceRequest(
        *request->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        state.MainInFlightRequest->CallContext->LWOrbit);

    // Original iovecs should be preserved in this request and pruned during
    // this forwarding on the tablet side
    state.RequestContext.ReadRequest.MutableIovecs()->Swap(
        request->Record.MutableIovecs());
    // Length should be preserved to validate payload size
    const ui64 length = request->Record.GetLength();
    state.RequestContext.ReadRequest.SetLength(length);

    SendTabletRequest<TEvService::TReadDataMethod>(
        ctx,
        state.RequestContext.RdmaEndpoint,
        state.RequestContext.ExternalReadDataPayload /* skipRdma */,
        std::move(request),
        GetCookie(RequestGeneration, 0),
        length + MaxRdmaResponseHeaderBytes);
}

NProto::TError TReadDataActor::ProcessExternalPayload(
    const TRope& payload,
    NProto::TReadDataResponse& readDataResponse)
{
    auto& state = GetState();

    ui64 bufferSize = readDataResponse.GetLength();
    if (payload.size() != bufferSize) {
        return MakeError(
            E_BADMSG,
            TStringBuilder()
                << "Payload has an incorrect size. Expected size: "
                << bufferSize << " Actual size: " << payload.size());
    }

    if (readDataResponse.GetBufferOffset() >= bufferSize) {
        return MakeError(
            E_BADMSG,
            TStringBuilder() << "Incorrect buffer offset. Buffer offset: "
                             << readDataResponse.GetBufferOffset()
                             << " Buffer size : " << bufferSize);
    }

    auto it = payload.begin() + readDataResponse.GetBufferOffset();
    ui64 remainingBufferSize = bufferSize - readDataResponse.GetBufferOffset();
    if (!state.RequestContext.ReadRequest.GetIovecs().empty()) {
        if (remainingBufferSize > state.RequestContext.ReadRequest.GetLength()) {
            return MakeError(
                E_BADMSG,
                TStringBuilder()
                    << "Payload size is more than iovecs size. Expected size: "
                    << state.RequestContext.ReadRequest.GetLength()
                    << " Actual size: " << remainingBufferSize);
        }

        for (auto& iovec: state.RequestContext.ReadRequest.GetIovecs()) {
            ui64 dataToWrite = Min(iovec.GetLength(), remainingBufferSize);
            if (dataToWrite == 0) {
                break;
            }
            TRopeUtils::Memcpy(
                reinterpret_cast<char*>(iovec.GetBase()),
                it,
                dataToWrite);
            remainingBufferSize -= dataToWrite;
            it += dataToWrite;
        }

        if (remainingBufferSize != 0) {
            return MakeError(
                E_BADMSG,
                TStringBuilder()
                    << "Failed to read buffer from payload. "
                       " Expected buffer size: "
                    << bufferSize << " Actual bytes copied from payload: "
                    << bufferSize - remainingBufferSize);
        }
    } else {
        auto& buffer = *readDataResponse.MutableBuffer();
        buffer.ReserveAndResize(remainingBufferSize);
        TRopeUtils::Memcpy(buffer.begin(), it, remainingBufferSize);
    }

    // Set the buffer offset to 0 because the response buffer/iovecs do not
    // contain data before the offset anymore
    readDataResponse.SetBufferOffset(0);

    return {};
}

void TReadDataActor::HandleReadDataResponse(
    const TEvService::TEvReadDataResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (ShouldSkipOutdatedResponse(
            ExtractRequestGeneration(ev->Cookie),
            "ReadDataResponse",
            ctx))
    {
        return;
    }

    auto& state = GetState();

    auto response = std::make_unique<TEvService::TEvReadDataResponse>();
    bool isResponseParsed = false;
    if (state.RequestContext.UseCustomReadDataResponseParser &&
        !state.RequestContext.ReadRequest.GetIovecs().empty())
    {
        auto buffer = ev->GetChainBuffer();
        // extended format is not used for ReadDataResponse, but we check it
        // just in case to avoid parsing errors
        if (buffer && !buffer->GetSerializationInfo().IsExtendedFormat) {
            auto ret = ParseReadDataResponse(
                *buffer,
                response->Record,
                *state.RequestContext.ReadRequest.MutableIovecs());
            if (!HasError(ret)) {
                isResponseParsed = true;
            } else {
                // report critical event and fallback to the default parser
                ReportReadDataResponseParserFailed(FormatError(ret));
                // Abort execution to detect parser failures in the tests
                Y_DEBUG_ABORT_UNLESS(isResponseParsed);
            }
        }
    }

    if (!isResponseParsed) {
        auto* msg = ev->Get();
        response->Record = std::move(msg->Record);

        ui64 bufferSize = response->Record.GetLength();
        if (response->Record.GetBuffer().empty() && bufferSize != 0) {
            if (msg->GetPayloadCount() != 1) {
                HandleError(
                    ctx,
                    MakeError(
                        E_BADMSG,
                        TStringBuilder()
                            << "Payload is unavailable or message has more "
                               "than one payload. Payload count: "
                            << msg->GetPayloadCount()));
                return;
            }
            auto err =
                ProcessExternalPayload(msg->GetPayload(0), response->Record);
            if (HasError(err)) {
                HandleError(ctx, err);
                return;
            }
        }
    }

    auto& record = response->Record;
    if (HasError(record)) {
        HandleError(ctx, record.GetError());
        return;
    }

    const auto& backendInfo = record.GetHeaders().GetBackendInfo();
    state.RequestContext.ShardState->SetIsOverloaded(
        backendInfo.GetIsOverloaded());

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "ReadData succeeded %lu data, backend-info: %s",
        record.GetBuffer().size(),
        backendInfo.ShortUtf8DebugString().Quote().c_str());

    MoveBufferToIovecsIfNeeded(ctx, record);

    SendResponse(ctx, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

void TReadDataActor::MoveBufferToIovecsIfNeeded(
    const TActorContext& ctx,
    NProto::TReadDataResponse& response)
{
    auto& state = GetState();

    if (state.RequestContext.ReadRequest.GetIovecs().empty() ||
        response.GetBuffer().empty())
    {
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "%s copying data to target iovecs",
        state.RequestContext.LogTag.c_str());
    auto currentOffset = response.GetBufferOffset();
    for (const auto& iovec: state.RequestContext.ReadRequest.GetIovecs()) {
        if (currentOffset >= response.GetBuffer().size()) {
            break;
        }
        auto dataToWrite =
            Min(iovec.GetLength(), response.GetBuffer().size() - currentOffset);
        if (dataToWrite > 0) {
            char* targetData = reinterpret_cast<char*>(iovec.GetBase());
            LOG_DEBUG(
                ctx,
                TFileStoreComponents::SERVICE,
                "%s copying %lu bytes to iovec at offset %lu to the target "
                "address "
                "%p",
                state.RequestContext.LogTag.c_str(),
                dataToWrite,
                currentOffset,
                targetData);
            memcpy(
                targetData,
                response.GetBuffer().data() + currentOffset,
                dataToWrite);
            currentOffset += dataToWrite;
        }
    }
    response.SetLength(
        response.GetBuffer().size() - response.GetBufferOffset());
    response.ClearBuffer();
    response.SetBufferOffset(0);
}

////////////////////////////////////////////////////////////////////////////////

void TReadDataActor::FillZeroIntervals()
{
    auto& state = GetState();

    if (state.RequestContext.ReadBlobDisabled) {
        // ReadBlobDisabled is a testing-only mode in which blobs are not read,
        // so the returned data is fake anyway. Zero-filling is skipped in this
        // mode because it would only burn CPU and distort the profile of the
        // read path: everything apart from the fresh data ranges is left as is.
        return;
    }

    for (const auto& zeroInterval: state.ZeroIntervals) {
        TRopeUtils::Memset(
            state.TargetBuffers.Begin() + zeroInterval.Start,
            0,
            zeroInterval.End - zeroInterval.Start);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TReadDataActor::ReplyTwoStageAndDie(const TActorContext& ctx)
{
    auto& state = GetState();

    auto response = std::make_unique<TEvService::TEvReadDataResponse>();

    // we apply fresh data ranges to the buffer only after all blobs are
    // read and applied
    for (const auto& freshDataRange:
         state.DescribeResponse.GetFreshDataRanges())
    {
        ui64 offset = freshDataRange.GetOffset();
        const TString& content = freshDataRange.GetContent();

        ApplyFreshDataRange(
            ctx,
            freshDataRange,
            state.TargetBuffers,
            state.OriginByteRange,
            state.RequestContext.BlockSize,
            state.RequestContext.ReadRequest.GetOffset(),
            state.RequestContext.ReadRequest.GetLength(),
            state.DescribeResponse,
            state.ZeroIntervals);

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "%s processed fresh data range size: %lu, offset: %lu",
            state.RequestContext.LogTag.c_str(),
            content.size(),
            offset);
    }

    FillZeroIntervals();

    // The actual file size may already be bigger than the returned one (see
    // TDescribeDataResponse::FileSize), it can only be used to clamp the read
    // range.
    const auto end =
        Min(state.DescribeResponse.GetFileSize(), state.OriginByteRange.End());
    if (end <= state.OriginByteRange.Offset) {
        state.BlockBuffer->clear();
    } else {
        const ui64 length = end - state.OriginByteRange.Offset;
        if (!state.RequestContext.ZeroCopyReadEnabled) {
            state.BlockBuffer->ReserveAndResize(length);
            response->Record.set_allocated_buffer(state.BlockBuffer.release());
        } else {
            response->Record.SetLength(length);
        }
    }

    MoveBufferToIovecsIfNeeded(ctx, response->Record);
    SendResponse(ctx, std::move(response));
}

void TReadDataActor::SendResponse(
    const TActorContext& ctx,
    std::unique_ptr<TEvService::TEvReadDataResponse> response)
{
    auto& state = GetState();

    FILESTORE_TRACK(
        ResponseSent_ServiceWorker,
        state.MainInFlightRequest->CallContext,
        "ReadData");

    CompleteRequestImpl<TEvService::TReadDataMethod>(
        ctx,
        response->Record,
        state.MainInFlightRequest,
        *InFlightRequests,
        state.RequestContext.RequestCookie);

    ctx.Send(
        state.RequestContext.Sender,
        response.release(),
        0 /* flags */,
        state.RequestContext.Cookie);

    ReleaseToPoolOrDie(ctx);
}

void TReadDataActor::ReleaseToPoolOrDie(const TActorContext& ctx)
{
    if (ServiceActorId) {
        RequestState.reset();
        Become(&TThis::StateIdle);
        NCloud::Send<TEvServicePrivate::TEvReleaseReadDataActor>(
            ctx,
            ServiceActorId);
    } else {
        Die(ctx);
    }
}

void TReadDataActor::HandleError(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    SendResponse(
        ctx,
        std::make_unique<TEvService::TEvReadDataResponse>(error));
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TReadDataActor::StateIdle)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvStartReadData, HandleStartReadData);
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        // Ignore responses left over from a completed request while idle.
        IgnoreFunc(TEvIndexTablet::TEvDescribeDataResponse);
        IgnoreFunc(TEvService::TEvReadDataResponse);
        IgnoreFunc(TEvBlobStorage::TEvGetResult);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::SERVICE_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

STFUNC(TReadDataActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvIndexTablet::TEvDescribeDataResponse,
            HandleDescribeDataResponse);

        HFunc(TEvService::TEvReadDataResponse, HandleReadDataResponse);

        HFunc(TEvBlobStorage::TEvGetResult, HandleReadBlobResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::SERVICE_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TReadDataActorPool::TReadDataActorPool(
    IProfileLogPtr profileLog,
    ITraceSerializerPtr traceSerializer,
    TInFlightRequestStoragePtr inFlightRequests)
    : TWorkerActorPool(
          [profileLog = std::move(profileLog),
           traceSerializer = std::move(traceSerializer),
           inFlightRequests =
               std::move(inFlightRequests)](TActorId parentActorId)
          {
              return new TReadDataActor(
                  profileLog,
                  traceSerializer,
                  inFlightRequests,
                  parentActorId);
          })
{}

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleReadData(
    const TEvService::TEvReadDataRequest::TPtr& ev,
    const TActorContext& ctx)
{
    TInstant startTime = ctx.Now();
    auto* msg = ev->Get();

    FILESTORE_TRACK(RequestReceived_Service, msg->CallContext, "ReadData");

    auto* session =
        GetAndValidateSession<TEvService::TReadDataMethod>(ctx, ev);
    if (!session) {
        return;
    }

    if (TryHandleControlNamespaceReadData(ctx, ev, session)) {
        return;
    }

    const auto& sessionId = GetSessionId(msg->Record);
    const ui64 seqNo = GetSessionSeqNo(msg->Record);
    const NProto::TFileStore& filestore = session->FileStore;

    // In handleless IO mode, if the handle is not set, we use the nodeId to
    // infer the shard number
    const ui32 shardNo = ExtractShardNoSafe(
        filestore,
        filestore.GetFeatures().GetAllowHandlelessIO() &&
                msg->Record.GetHandle() == InvalidHandle
            ? msg->Record.GetNodeId()
            : msg->Record.GetHandle());

    auto [fsId, error] = SelectShard(
        ctx,
        sessionId,
        seqNo,
        msg->Record.GetHeaders().GetDisableMultiTabletForwarding(),
        TEvService::TReadDataMethod::Name,
        msg->CallContext->RequestId,
        filestore,
        shardNo);

    if (HasError(error)) {
        auto response = std::make_unique<TEvService::TEvReadDataResponse>(
            std::move(error));
        return NCloud::Reply(ctx, *ev, std::move(response));
    }

    if (fsId) {
        msg->Record.SetFileSystemId(fsId);
    }

    if (msg->Record.IovecsSize() > 0) {
        ui64 totalIovecLength = 0;
        for (const auto& iovec: msg->Record.GetIovecs()) {
            totalIovecLength += iovec.GetLength();
        }
        if (totalIovecLength < msg->Record.GetLength()) {
            auto response = std::make_unique<TEvService::TEvReadDataResponse>(
                ErrorInvalidArgument(Sprintf("Total iovec length %lu is less than requested read length %lu",
                    totalIovecLength, msg->Record.GetLength())));
            return NCloud::Reply(ctx, *ev, std::move(response));
        }
    }

    const bool isShardNoValid = shardNo > 0 && !fsId.empty();
    auto shardState = isShardNoValid
        ? session->AccessShardState(shardNo - 1)
        : session->AccessMainTabletState();

    const ui32 twoStageReadThreshold =
        filestore.GetFeatures().GetTwoStageReadThreshold()
        ? filestore.GetFeatures().GetTwoStageReadThreshold()
        : StorageConfig->GetTwoStageReadThreshold();

    //
    // For large requests we conservatively decide not to use tablet-side
    // network for the data in order not to overload the tablet-side NIC.
    //
    // For small requests we use tablet-side reads only if the tablet doesn't
    // consider itself to be overloaded.
    //
    // Later on we can start taking NIC usage into account for the IsOverloaded
    // flag but right now we don't expect it to take network usage into account.
    //

    const bool useTwoStageRead = IsTwoStageReadEnabled(filestore)
        && (msg->Record.GetLength() >= twoStageReadThreshold
            || shardState->GetIsOverloaded());

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "read data %s, use-two-stage-read: %d, shard-is-overloaded: %d",
        msg->Record.DebugString().Quote().c_str(),
        useTwoStageRead,
        shardState->GetIsOverloaded());

    TChecksumCalcInfo checksumCalcInfo;
    const bool blockChecksumsEnabled =
        filestore.GetFeatures().GetBlockChecksumsInProfileLogEnabled()
        || StorageConfig->GetBlockChecksumsInProfileLogEnabled();
    if (blockChecksumsEnabled) {
        checksumCalcInfo = TChecksumCalcInfo(
            filestore.GetBlockSize(),
            msg->Record.GetIovecs());
    }

    // Zero-copy read optimization is only applicable when iovecs are provided.
    const bool zeroCopyReadEnabled =
        filestore.GetFeatures().GetZeroCopyReadEnabled() &&
        !msg->Record.GetIovecs().empty();

    auto rdmaEndpoint = RdmaEndpoints.Value(
        msg->Record.GetFileSystemId(),
        nullptr /* defaultValue */);

    TReadRequestContext context(
        std::move(msg->Record),
        filestore.GetFileSystemId(),
        filestore.GetBlockSize(),
        filestore.GetFeatures().GetReadBlobDisabled(),
        session->RequestStats,
        ev->Sender,
        ev->Cookie,
        std::move(msg->CallContext),
        std::move(checksumCalcInfo),
        startTime,
        GenerateRequestCookie(),
        session->ClientId,
        std::move(shardState),
        session->MediaKind,
        useTwoStageRead,
        // UseCustomReadDataResponseParser is deprecated and not compatible
        // with ExternalReadDataPayload
        filestore.GetFeatures().GetUseCustomReadDataResponseParser() &&
            !filestore.GetFeatures().GetExternalReadDataPayload(),
        zeroCopyReadEnabled,
        filestore.GetFeatures().GetExternalReadDataPayload(),
        std::move(rdmaEndpoint));

    if (StorageConfig->GetPermanentReadWriteDataActorsEnabled()) {
        auto request = std::make_unique<TEvStartReadData>(std::move(context));
        NCloud::Send(
            ctx,
            ReadDataActorPool.GetOrCreateActor(ctx),
            std::move(request));
    } else {
        auto actor = std::make_unique<TReadDataActor>(
            ProfileLog,
            TraceSerializer,
            InFlightRequests,
            TActorId{});
        actor->Initialize(std::move(context));
        NCloud::Register(ctx, std::move(actor));
    }
}

void TStorageServiceActor::HandleReleaseReadDataActor(
    const TEvServicePrivate::TEvReleaseReadDataActor::TPtr& ev,
    const TActorContext&)
{
    ReadDataActorPool.ReleaseActor(ev->Sender);
}

}   // namespace NCloud::NFileStore::NStorage
