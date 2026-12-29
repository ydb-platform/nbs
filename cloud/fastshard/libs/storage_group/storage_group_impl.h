#pragma once

#include "storage_group.h"
#include "storage_group_inflight.h"
#include "storage_group_proxy.h"

#include <cloud/fastshard/libs/common/context.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/event.h>
#include <silk/fibers/future.h>
#include <silk/fibers/mutex.h>
#include <silk/fibers/sequencer.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <atomic>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// Layout header for initialized groups. Pages 1-7 reserved for the future.

struct TStorageGroupHeader
{
    static constexpr ui64 Magic = 0x4653545348415244; // FSTSHARD
    static constexpr ui32 CurrentVersion = 1;
    static constexpr ui32 StorageGroupReservedPages = 8;

    ui64 MagicNumber = Magic;
    ui32 Version:8 = CurrentVersion;
    ui32 GroupType:24 = 0;
    ui32 PageSize = 0;
    ui64 DeviceUUIDHash = 0;

    bool operator==(const TStorageGroupHeader&) const = default;
};

static_assert(sizeof(TStorageGroupHeader) == 24);
static_assert(std::is_trivially_copyable_v<TStorageGroupHeader>);

////////////////////////////////////////////////////////////////////////////////
// Shift page # to and from physical offset.

NProto::TError ShiftToDevice(NProto::TWriteLogRecordRequest& request);
NProto::TError ShiftToDevice(NProto::TReadPagesRequest& request);
NProto::TError ShiftToClient(TVector<TPageGroup>* pageGroups);

////////////////////////////////////////////////////////////////////////////////
// A periodic job of the group, with sync stop in TearDown.

struct TLoop
{
    TDuration Period;

    // False stops the loop.
    std::function<bool()> Body;
    silk::FiberEvent Stop;
    silk::FiberFuture Done;
};

using TLoopPtr = std::shared_ptr<TLoop>;

TResultOrError<TLoopPtr> RunLoop(TDuration period, std::function<bool()> body);

////////////////////////////////////////////////////////////////////////////////

// TODO-6957: get rid of it, gracefully handle errors
class TGroupHealth
{
public:
    void Fail(const NProto::TError& error);

    bool IsBroken() const
    {
        return BrokenFlag.load(std::memory_order_acquire);
    }

    NProto::TError GetError() const;

private:
    mutable silk::FiberMutex Mutex;
    NProto::TError Error;
    std::atomic<bool> BrokenFlag{false};
};

////////////////////////////////////////////////////////////////////////////////

using TDeviceProxies = TVector<IDeviceProxyPtr>;
using TDeviceProxiesPtr = std::shared_ptr<const TDeviceProxies>;

class TGroupState
{
public:
    TStorageGroupConfig Config;
    ITimerPtr Timer;
    // Kind of group, as stored in device headers.
    const ui32 GroupType;
    TGroupHealth Health;

    TVector<TLoopPtr> Loops;
    TInflightTracker InflightTracker;

    std::atomic<bool> Initialized = false;
    std::atomic<ui64> RequestId = 1;

    ui64 Generation = 0;

    // Highest lsn the group has acked so far.
    silk::FiberSequencer QuorumLsn;

    // Highest lsn acked by every device.
    silk::FiberSequencer ConfirmedLsn;
    ui64 LowWatermarkPushed = 0;

private:
    mutable silk::FiberMutex DevicesLock;
    TDeviceProxiesPtr Devices;

public:
    TGroupState(
            TStorageGroupConfig config,
            ITimerPtr timer,
            TDeviceProxiesPtr devices,
            ui32 groupType)
        : Config(std::move(config))
        , Timer(std::move(timer))
        , GroupType(groupType)
        , Devices(std::move(devices))
    {}

    NProto::TError CheckReady() const;

    TDeviceProxiesPtr GetDevices() const;

    // Cancels and drains the requests in flight, then stops the loops.
    void Stop();
};

using TGroupStatePtr = std::shared_ptr<TGroupState>;

////////////////////////////////////////////////////////////////////////////////

// Runs @p body every @p period as a request of the group, while the group
// lives and is not broken.
template <typename TState, typename TBody>
TResultOrError<TLoopPtr> RunLoop(
    const std::shared_ptr<TState>& state,
    TDuration period,
    TBody body)
{
    return RunLoop(
        period,
        [ref = std::weak_ptr<TState>(state), body = std::move(body)]
        {
            auto state = ref.lock();
            if (!state || state->Health.IsBroken()) {
                return false;
            }

            TInflightRequest op(state->RequestId++);
            if (HasError(state->InflightTracker.Add(op))) {
                return false;
            }

            body(op.Ctx, *state);
            state->InflightTracker.Remove(op);
            return true;
        });
}

////////////////////////////////////////////////////////////////////////////////
// System loops.

void PushLowWatermark(
    TFastShardContext& ctx,
    TGroupHealth& health,
    IDeviceProxy& proxy,
    ui64 lsn);

void RenewSession(
    TFastShardContext& ctx,
    TGroupHealth& health,
    IDeviceProxy& proxy,
    ui64 generation);

////////////////////////////////////////////////////////////////////////////////

using TProxyCall = std::function<
    NProto::TError(TFastShardContext& ctx, ui32 index, IDeviceProxy& proxy)>;

// Calls every proxy on a fiber of its own and waits for all of them.
// Joins all, returns first error if any.
NProto::TError ForEachProxy(
    TFastShardContext& ctx,
    const TDeviceProxies& proxies,
    const TProxyCall& call);

NProto::TError StartRenewSessionsLoop(const TGroupStatePtr& state);

// Acquires every device, checks its header, writes one to a blank device.
NProto::TError InitDevices(TFastShardContext& ctx, const TGroupState& state);

NProto::TError StartLowWatermarkLoop(const TGroupStatePtr& state);

void ReleaseDevice(TGroupState& state);

}   // namespace NCloud::NFastShard
