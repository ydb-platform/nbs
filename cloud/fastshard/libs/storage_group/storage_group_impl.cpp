#include "storage_group_impl.h"

#include "storage_group_helpers.h"

#include <cloud/fastshard/libs/fiber/event.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/util/logger.h>

#include <util/stream/format.h>
#include <util/string/builder.h>

#include <memory>
#include <mutex>
#include <shared_mutex>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 ReservedPages = TStorageGroupHeader::StorageGroupReservedPages;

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

struct TProxyCallParams
{
    const TProxyCall* Call;
    IDeviceProxy* Proxy;
    ui32 Index;
    TFastShardContext* Ctx;
    NProto::TError* Error;
};

int ProxyCallFiberMain(TProxyCallParams* params) noexcept
{
    *params->Error = (*params->Call)(
        *params->Ctx,
        params->Index,
        *params->Proxy);

    return 0;
}

void RenewSessionsLoop(TFastShardContext& ctx, TGroupState& state)
{
    ForEachProxy(
        ctx,
        *state.GetDevices(),
        [&](TFastShardContext& ctx, ui32, IDeviceProxy& proxy) {
            RenewSession(ctx, state.Health, proxy, state.Generation);
            return NProto::TError{};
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
        *state.GetDevices(),
        [&](TFastShardContext& ctx, ui32, IDeviceProxy& proxy)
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

TDeviceProxiesPtr TGroupState::GetDevices() const
{
    std::shared_lock g(DevicesLock);
    return Devices;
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
    IDeviceProxy& proxy,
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
    IDeviceProxy& proxy,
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
    const TDeviceProxies& proxies,
    const TProxyCall& call)
{
    const ui32 count = proxies.size();
    TVector<silk::FiberFuture> futures(count);
    TVector<NProto::TError> errors(count);

    for (ui32 i = 0; i < count; ++i) {
        const int r = silk::FiberScheduler::run(
            ProxyCallFiberMain,
            TProxyCallParams{
                .Call = &call,
                .Proxy = proxies[i].get(),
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
        *state.GetDevices(),
        [&](TFastShardContext& ctx, ui32, IDeviceProxy& proxy)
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
        *state.GetDevices(),
        [&](TFastShardContext& ctx, ui32, IDeviceProxy& proxy)
        {
            auto error = proxy.Init(ctx, groupType);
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
        *state.GetDevices(),
        [&](TFastShardContext& ctx, ui32, IDeviceProxy& proxy)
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
