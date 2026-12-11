#include "storage_group_impl.h"

#include "storage_group_helpers.h"

#include <cloud/fastshard/libs/fiber/event.h>

#include <cloud/storage/core/libs/common/zeroes.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/util/logger.h>

#include <util/digest/city.h>
#include <util/stream/format.h>
#include <util/string/builder.h>

#include <cstring>
#include <mutex>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 ReservedPages = TStorageGroupHeader::StorageGroupReservedPages;

ui64 HashDeviceUUID(TStringBuf deviceUUID)
{
    return CityHash64(deviceUUID.data(), deviceUUID.size());
}

NProto::TError CheckPageRange(ui64 firstPageNo, ui64 pageCount)
{
    // firstPageNo + ReservedPages + pageCount must not wrap around.
    if (firstPageNo > Max<ui64>() - ReservedPages ||
        pageCount > Max<ui64>() - ReservedPages - firstPageNo)
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "page range [" << firstPageNo << ", +" << pageCount
                << ") overflows internal page reserve");
    }

    return {};
}

NProto::TError InitializeDevice(
    TFastShardContext& ctx,
    const TStorageGroupConfig& config,
    ui32 groupType,
    TDeviceProxy& proxy)
{
    TStorageGroupHeader header;
    header.GroupType = groupType;
    header.PageSize = config.PageSize;
    header.DeviceUUIDHash = HashDeviceUUID(proxy.DeviceUUID);

    NProto::TWriteLogRecordRequest request;
    FillHeaders(config, request.MutableHeaders());
    request.SetLogSequenceNumber(1);

    auto* pg = request.AddPageGroups();
    pg->SetFirstPageNo(0);

    auto& content = *pg->AddContent();
    content.resize(config.PageSize, '\0');
    std::memcpy(content.begin(), &header, sizeof(header));

    SILK_INFO("sg init: writing header to %s", proxy.DeviceUUID.c_str());

    return proxy.Write(ctx, request);
}

struct TProxyCallParams
{
    const TProxyCall* Call;
    TDeviceProxy* Proxy;
    ui32 Index;
    TFastShardContext* Ctx;
    NProto::TError* Error;
};

int ProxyCallFiberMain(TProxyCallParams* params) noexcept
{
    *params->Error =
        (*params->Call)(*params->Ctx, params->Index, *params->Proxy);
    return 0;
}

void RenewSessionsLoop(TFastShardContext& ctx, TGroupState& state)
{
    ForEachProxy(
        ctx,
        state,
        [&](TFastShardContext& ctx, ui32, TDeviceProxy& proxy)
            -> NProto::TError
        {
            RenewSession(ctx, state.Health, proxy, state.Generation);
            return {};
        });
}

void PushLowWatermarkLoop(TFastShardContext& ctx, TGroupState& state)
{
    const ui64 confirmed = state.ConfirmedLsn.get();
    const ui64 prev = state.InflightTracker.GetLowestInflightPrevLsn();

    ui64 watermark = confirmed;
    if (prev != 0) {
        watermark = Min(confirmed, prev);
    }

    if (watermark <= state.LowWatermarkPushed) {
        return;
    }

    ForEachProxy(
        ctx,
        state,
        [&](TFastShardContext& ctx, ui32, TDeviceProxy& proxy)
            -> NProto::TError
        {
            PushLowWatermark(ctx, state.Health, proxy, watermark);
            return {};
        });

    state.LowWatermarkPushed = watermark;
}

int LoopFiberMain(TLoopPtr* params) noexcept
{
    auto& loop = **params;
    for (;;) {
        if (WaitFor(loop.Stop, loop.Period)) {
            break;
        }

        if (!loop.Body()) {
            break;
        }
    }

    return 0;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError ShiftToDevice(NProto::TWriteLogRecordRequest& request)
{
    for (auto& pg: *request.MutablePageGroups()) {
        auto error = CheckPageRange(pg.GetFirstPageNo(), pg.ContentSize());
        if (HasError(error)) {
            return error;
        }

        pg.SetFirstPageNo(pg.GetFirstPageNo() + ReservedPages);
    }

    return {};
}

NProto::TError ShiftToDevice(NProto::TReadPagesRequest& request)
{
    for (auto& ref: *request.MutablePageGroupRefs()) {
        auto error = CheckPageRange(ref.GetFirstPageNo(), ref.GetPageCount());
        if (HasError(error)) {
            return error;
        }

        ref.SetFirstPageNo(ref.GetFirstPageNo() + ReservedPages);
    }

    return {};
}

NProto::TError ShiftToClient(TVector<TPageGroup>* pageGroups)
{
    for (auto& pg: *pageGroups) {
        if (pg.FirstPageNo < ReservedPages) {
            const ui64 pageNo = pg.FirstPageNo;
            pageGroups->clear();
            return MakeError(
                E_FAIL,
                TStringBuilder()
                    << "device answered with reserved page " << pageNo);
        }

        pg.FirstPageNo -= ReservedPages;
    }

    return {};
}

NProto::TError ValidateDevice(
    TFastShardContext& ctx,
    const TStorageGroupConfig& config,
    ui32 groupType,
    TDeviceProxy& proxy)
{
    NProto::TReadPagesRequest request;
    FillHeaders(config, request.MutableHeaders());

    auto* ref = request.AddPageGroupRefs();
    ref->SetPageSize(config.PageSize);
    ref->SetFirstPageNo(0);
    ref->SetPageCount(1);

    NProto::TReadPagesResponse response;
    auto error = proxy.Read(ctx, request, &response);
    if (HasError(error)) {
        return error;
    }

    const auto& groups = response.GetPageGroups();
    if (groups.size() != 1 || groups.Get(0).ContentSize() != 1) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << proxy.DeviceUUID << " header read returned "
                << groups.size() << " page groups instead of one page");
    }

    const auto& content = groups.Get(0).GetContent(0);
    if (content.size() != config.PageSize) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << proxy.DeviceUUID << " header page is " << content.size()
                << " bytes instead of " << config.PageSize);
    }

    if (IsAllZeroes(content.data(), content.size())) {
        return InitializeDevice(ctx, config, groupType, proxy);
    }

    TStorageGroupHeader header;
    std::memcpy(&header, content.data(), sizeof(header));

    if (header.MagicNumber != TStorageGroupHeader::Magic ||
        header.Version != TStorageGroupHeader::CurrentVersion ||
        header.GroupType != groupType ||
        header.PageSize != config.PageSize ||
        header.DeviceUUIDHash != HashDeviceUUID(proxy.DeviceUUID))
    {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << proxy.DeviceUUID << " header mismatch: " << header
                << ", expected page size " << config.PageSize);
    }

    proxy.SeedLsn(response.GetLastAckedLogSequenceNumber());
    return {};
}

////////////////////////////////////////////////////////////////////////////////

void TGroupHealth::Fail(const NProto::TError& error)
{
    {
        std::lock_guard g(Mutex);
        Error = MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "storage group broken: "
                << FormatError(error));

        SILK_ERROR("%s", FormatError(Error).c_str());
    }

    BrokenFlag.store(true, std::memory_order_release);
}

NProto::TError TGroupHealth::GetError() const
{
    std::lock_guard g(Mutex);
    return Error;
}

NProto::TError TGroupState::CheckReady() const
{
    if (!Initialized) {
        return MakeError(E_REJECTED, "storage group is not initialized");
    }

    if (Health.IsBroken()) {
        return Health.GetError();
    }

    return {};
}

void TGroupState::Stop()
{
    InflightTracker.Stop();

    for (const auto& loop: Loops) {
        loop->Stop.set();
    }

    for (const auto& loop: Loops) {
        Y_UNUSED(loop->Done.wait());
    }
}

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TLoopPtr> RunLoop(TDuration period, std::function<bool()> body)
{
    auto loop = std::make_shared<TLoop>();
    loop->Period = period;
    loop->Body = std::move(body);

    const int r = silk::FiberScheduler::run(
        LoopFiberMain,
        TLoopPtr(loop),
        &loop->Done);

    if (r) {
        return MakeSpawnError(r);
    }

    return loop;
}

void PushLowWatermark(
    TFastShardContext& ctx,
    TGroupHealth& health,
    TDeviceProxy& proxy,
    ui64 lsn)
{
    auto error = proxy.AdvanceLsnLowWatermark(ctx, lsn);
    if (!HasError(error)) {
        return;
    }

    if (GetErrorKind(error) != EErrorKind::ErrorRetriable) {
        health.Fail(error);
        return;
    }

    SILK_WARN("sg low watermark not delivered: %s", FormatError(error).c_str());
}

void RenewSession(
    TFastShardContext& ctx,
    TGroupHealth& health,
    TDeviceProxy& proxy,
    ui64 generation)
{
    auto error = proxy.Acquire(ctx, generation);
    if (!HasError(error)) {
        return;
    }

    const auto kind = GetErrorKind(error);
    if (kind == EErrorKind::ErrorSession || kind == EErrorKind::ErrorFatal) {
        health.Fail(error);
        return;
    }

    SILK_WARN("sg session not renewed: %s", FormatError(error).c_str());
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError ForEachProxy(
    TFastShardContext& ctx,
    const TGroupState& state,
    const TProxyCall& call)
{
    const ui32 count = state.Proxies.size();
    TVector<silk::FiberFuture> futures(count);
    TVector<NProto::TError> errors(count);

    for (ui32 i = 0; i < count; ++i) {
        const int r = silk::FiberScheduler::run(
            ProxyCallFiberMain,
            TProxyCallParams{
                .Call = &call,
                .Proxy = state.Proxies[i].get(),
                .Index = i,
                .Ctx = &ctx,
                .Error = &errors[i]},
            &futures[i]);
        if (r) {
            errors[i] = MakeSpawnError(r);
            futures[i].set(0);
        }
    }

    for (auto& future: futures) {
        future.wait();
    }

    for (const auto& error: errors) {
        if (HasError(error)) {
            return error;
        }
    }

    return {};
}

NProto::TError AcquireDevices(TFastShardContext& ctx, const TGroupState& state)
{
    return ForEachProxy(
        ctx,
        state,
        [&](TFastShardContext& ctx, ui32, TDeviceProxy& proxy)
        {
            return proxy.Acquire(ctx, state.Generation);
        });
}

NProto::TError StartRenewSessionsLoop(const TGroupStatePtr& state)
{
    auto loop = RunLoop(
        state,
        state->Config.ReacquirePeriod,
        RenewSessionsLoop);

    if (HasError(loop)) {
        return loop.GetError();
    }

    state->Loops.push_back(loop.ExtractResult());
    return {};
}

NProto::TError ValidateDevices(
    TFastShardContext& ctx,
    const TGroupState& state,
    ui32 groupType)
{
    return ForEachProxy(
        ctx,
        state,
        [&](TFastShardContext& ctx, ui32, TDeviceProxy& proxy)
        {
            auto error = ValidateDevice(ctx, state.Config, groupType, proxy);
            if (HasError(error)) {
                SILK_ERROR(
                    "sg device validation failed: %s",
                    FormatError(error).c_str());
            }

            return error;
        });
}

NProto::TError StartLowWatermarkLoop(const TGroupStatePtr& state)
{
    auto loop = RunLoop(
        state,
        state->Config.LowWatermarkPeriod,
        PushLowWatermarkLoop);

    if (HasError(loop)) {
        return loop.GetError();
    }

    state->Loops.push_back(loop.ExtractResult());
    return {};
}

void ReleaseDevices(TGroupState& state)
{
    state.Stop();

    TFastShardContext ctx(state.RequestId++);
    auto error = ForEachProxy(
        ctx,
        state,
        [&](TFastShardContext& ctx, ui32, TDeviceProxy& proxy)
        {
            return proxy.Release(ctx, state.Generation);
        });

    if (HasError(error)) {
        SILK_WARN("sg release error=%s", FormatError(error).c_str());
    }
}

}   // namespace NCloud::NFastShard

////////////////////////////////////////////////////////////////////////////////

template <>
void Out<NCloud::NFastShard::TStorageGroupHeader>(
    IOutputStream& out,
    const NCloud::NFastShard::TStorageGroupHeader& header)
{
    out << "{Magic: " << Hex(header.MagicNumber)
        << ", Version: " << static_cast<ui32>(header.Version)
        << ", GroupType: " << static_cast<ui32>(header.GroupType)
        << ", PageSize: " << header.PageSize
        << ", DeviceUUIDHash: " << Hex(header.DeviceUUIDHash) << "}";
}
