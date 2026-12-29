#include "storage_group_quorum.h"

#include "storage_group_helpers.h"
#include "storage_group_impl.h"
#include "storage_group_inflight.h"
#include "storage_group_proxy.h"

#include <cloud/fastshard/libs/common/context.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/fibers/sequencer.h>
#include <silk/util/logger.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <utility>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

// Stored in TStorageGroupHeader::GroupType, i.e. it is a part of the on-disk
// format.
constexpr ui32 QuorumMirrorGroupType = 1;

////////////////////////////////////////////////////////////////////////////////

struct TQuorumState: TGroupState
{
    ui32 WriteQuorum = 0;

    std::atomic<ui32> Selector = 0;

    using TGroupState::TGroupState;
};

using TQuorumStatePtr = std::shared_ptr<TQuorumState>;

////////////////////////////////////////////////////////////////////////////////

struct TWriteState: public TInflightRequest
{
    NProto::TWriteLogRecordRequest Request;
    TDeviceProxiesPtr Devices;
    silk::FiberSequencer Acked;

    std::atomic<ui32> Done = 0;

    TWriteState(ui64 requestId, TLsnLink link)
        : TInflightRequest(requestId, link)
    {}

    void Finish(TQuorumState& state)
    {
        if (++Done == Devices->size()) {
            if (Acked.get() == Devices->size()) {
                state.ConfirmedLsn.advance(Link.Lsn);
            }

            state.InflightTracker.Remove(*this);
        }
    }
};

using TWriteStatePtr = std::shared_ptr<TWriteState>;

struct TWriteDispatchParams
{
    TQuorumStatePtr State;
    TWriteStatePtr Op;
    IDeviceProxyPtr Proxy;
};

int WriteDispatchFiberMain(TWriteDispatchParams* params) noexcept
{
    auto& state = *params->State;
    auto& proxy = *params->Proxy;

    auto error = proxy.Write(params->Op->Ctx, params->Op->Request);
    // The proxy has already retried per the policy: whatever error is left
    // is final for this device.
    if (HasError(error)) {
        // Break the group first, so the writer this wakes finds it broken.
        if (!params->Op->Ctx.Cancel.isSet()) {
            state.Health.Fail(error);
        }
        params->Op->Acked.stop();
    } else {
        params->Op->Acked.increment();
    }

    params->Op->Finish(state);
    return 0;
}

////////////////////////////////////////////////////////////////////////////////

using TJournalRecords =
    google::protobuf::RepeatedPtrField<NProto::TJournalRecord>;

ui64 GetLastLsn(const NProto::TReadJournalTailResponse& journal)
{
    if (!journal.GetRecords().empty()) {
        return journal.GetRecords().rbegin()->GetLogSequenceNumber();
    }

    return 0;
}

NProto::TError ReplayOnDevicesBehind(
    TFastShardContext& ctx,
    const TQuorumState& state,
    const TDeviceProxies& devices,
    const TVector<ui64>& maxLsnPerDevice,
    ui64 maxKnownLsn,
    const TJournalRecords& records)
{
    // Where each device's replay starts in the records; -1 for none.
    TVector<int> startPositions(maxLsnPerDevice.size(), -1);
    for (ui32 i = 0; i < maxLsnPerDevice.size(); ++i) {
        if (maxLsnPerDevice[i] == maxKnownLsn) {
            continue;
        }

        const auto it = std::upper_bound(
            records.begin(),
            records.end(),
            maxLsnPerDevice[i],
            [](ui64 lsn, const NProto::TJournalRecord& record)
            {
                return lsn < record.GetLogSequenceNumber();
            });

        if (it == records.end()) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "journal tail does not continue "
                    << devices[i]->GetDeviceUUID() << " from lsn "
                    << maxLsnPerDevice[i]);
        }

        startPositions[i] = std::distance(records.begin(), it);
    }

    return ForEachProxy(
        ctx,
        devices,
        [&](TFastShardContext& ctx, ui32 index, IDeviceProxy& proxy)
            -> NProto::TError
        {
            for (int i = startPositions[index]; i >= 0 && i < records.size(); ++i) {
                NProto::TDeviceRequestHeaders headers;
                FillHeaders(state.Config, &headers);
                auto error = proxy.Write(
                    ctx,
                    MakeReplayRequest(
                        std::move(headers),
                        records[i]));

                if (HasError(error)) {
                    return error;
                }
            }

            return {};
        });
}

// Read records above @p afterLsn, from a device at @p maxKnownLsn.
NProto::TError ReadRecordsAbove(
    TFastShardContext& ctx,
    IDeviceProxy& source,
    ui64 afterLsn,
    ui64 maxKnownLsn,
    NProto::TReadJournalTailResponse* tail)
{
    auto error = source.ReadJournalTail(
        ctx,
        afterLsn,
        0 /*no limit*/,
        tail);

    if (HasError(error)) {
        return error;
    }

    if (GetLastLsn(*tail) != maxKnownLsn) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "journal of " << source.GetDeviceUUID()
                << " does not reach from lsn " << afterLsn << " to "
                << maxKnownLsn);
    }

    return {};
}

// Reads what the slowest device lacks from the most advanced one and replays
// it onto everyone behind. Where each device is was learnt at validation:
// from its header read, or from the header page written to it.
NProto::TError RebuildJournal(TFastShardContext& ctx, TQuorumState& state)
{
    const auto devices = state.GetDevices();
    TVector<ui64> maxLsnPerDevice(devices->size());
    for (ui32 i = 0; i < devices->size(); ++i) {
        maxLsnPerDevice[i] = (*devices)[i]->GetLastAckedLsn();
    }

    auto low =
        std::min_element(maxLsnPerDevice.begin(), maxLsnPerDevice.end());
    auto high =
        std::max_element(maxLsnPerDevice.begin(), maxLsnPerDevice.end());

    if (*low < *high) {
        const ui32 source = std::distance(maxLsnPerDevice.begin(), high);

        NProto::TReadJournalTailResponse tail;
        auto error = ReadRecordsAbove(
            ctx,
            *(*devices)[source],
            *low,
            *high,
            &tail);

        if (HasError(error)) {
            return error;
        }

        error = ReplayOnDevicesBehind(
            ctx,
            state,
            *devices,
            maxLsnPerDevice,
            *high,
            tail.GetRecords());

        if (HasError(error)) {
            return error;
        }
    }

    state.QuorumLsn.advance(*high);
    state.ConfirmedLsn.advance(*high);

    SILK_INFO("sg rebuild: every device at lsn %lu", *high);
    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TQuorumMirroredStorageGroup final: public IStorageGroup
{
private:
    TQuorumStatePtr State;

public:
    TQuorumMirroredStorageGroup(
        TStorageGroupConfig config,
        TVector<TStorageDevice> devices,
        ITimerPtr timer)
    {
        TDeviceProxies proxies;
        proxies.reserve(devices.size());
        for (auto& device: devices) {
            proxies.push_back(CreateDeviceProxy(
                std::move(device),
                config,
                timer));
        }

        State = std::make_shared<TQuorumState>(
            std::move(config),
            std::move(timer),
            std::make_shared<TDeviceProxies>(std::move(proxies)),
            QuorumMirrorGroupType);

        State->WriteQuorum = devices.size() / 2 + 1;
    }

    TResultOrError<ui64> Init(ui64 generation) override
    {
        State->Generation = generation;

        if (State->GetDevices()->empty()) {
            return MakeError(E_ARGUMENT, "empty device configuration");
        }

        TInflightRequest op(State->RequestId++);
        if (auto error = State->InflightTracker.Add(op); HasError(error)) {
            return error;
        }

        auto result = DoInit(op.Ctx);
        State->InflightTracker.Remove(op);
        return result;
    }

    void TearDown() override
    {
        ReleaseDevice(*State);
    }

    NProto::TError WriteLogRecord(
        NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override
    {
        if (auto error = State->CheckReady(); HasError(error)) {
            return error;
        }

        if (link.Lsn <= link.PrevLsn) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "lsn " << link.Lsn
                    << " must be above the previous one "
                    << link.PrevLsn);
        }

        FillHeaders(State->Config, &headers);
        auto op = std::make_shared<TWriteState>(State->RequestId++, link);
        op->Request = MakeWriteLogRecordRequest(
            std::move(headers),
            pageGroups,
            link);
        if (auto error = ShiftToDevice(op->Request); HasError(error)) {
            return error;
        }

        SILK_DEBUG("sg write: %s", DebugMessage(op->Request).c_str());
        if (auto error = State->InflightTracker.Add(*op); HasError(error)) {
            return error;
        }

        op->Devices = State->GetDevices();
        const ui32 threshold = State->Config.WriteBackpressureThreshold;
        ui32 quorum = State->WriteQuorum;
        if (threshold &&
            State->InflightTracker.GetInflightCount() > threshold)
        {
            quorum = op->Devices->size();
        }

        return DoWrite(op, quorum);
    }

    NProto::TError ReadPages(
        NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override
    {
        if (auto error = State->CheckReady(); HasError(error)) {
            return error;
        }

        pageGroups->clear();
        FillHeaders(State->Config, &headers);
        auto request = MakeReadPagesRequest(
            std::move(headers),
            pageGroupRefs,
            State->Config.PageSize);

        if (auto error = ShiftToDevice(request); HasError(error)) {
            return error;
        }

        TInflightRequest op(State->RequestId++);
        if (auto error = State->InflightTracker.Add(op); HasError(error)) {
            return error;
        }

        auto error = DoRead(op.Ctx, request, pageGroups);
        State->InflightTracker.Remove(op);

        return error;
    }

    TResultOrError<EDeviceReplicationState> MigrateDevice(
        const TString& sourceUUID,
        TStorageDevice target) override
    {
        Y_UNUSED(sourceUUID, target);
        return MakeError(E_NOT_IMPLEMENTED, "MigrateDevice is not implemented");
    }

    NProto::TError CompleteMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "CompleteMigration is not implemented");
    }

    NProto::TError AbortMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "AbortMigration is not implemented");
    }

private:
    TResultOrError<ui64> DoInit(TFastShardContext& ctx)
    {
        auto error = InitDevices(ctx, *State);
        if (HasError(error)) {
            return error;
        }

        error = StartRenewSessionsLoop(State);
        if (HasError(error)) {
            return error;
        }

        error = RebuildJournal(ctx, *State);
        if (HasError(error)) {
            return error;
        }

        error = StartLowWatermarkLoop(State);
        if (HasError(error)) {
            return error;
        }

        State->Initialized = true;
        return State->QuorumLsn.get();
    }

    NProto::TError DoWrite(const TWriteStatePtr& op, ui32 required)
    {
        for (const auto& proxy: *op->Devices) {
            const int r = silk::FiberScheduler::run(
                WriteDispatchFiberMain,
                TWriteDispatchParams{
                    .State = State,
                    .Op = op,
                    .Proxy = proxy},
                nullptr);
            if (r) {
                State->Health.Fail(MakeSpawnError(r));
                op->Acked.stop();
                op->Finish(*State);
            }
        }

        const int cancelled = op->Acked.wait(required);

        // Check overall health first
        if (State->Health.IsBroken()) {
            return State->Health.GetError();
        }

        if (cancelled) {
            return MakeError(E_REJECTED, "write cancelled");
        }

        // Publish before acking the caller. Quorum is monotonic, so we
        // do not care about actual ordering here.
        State->QuorumLsn.advance(op->Link.Lsn);

        return {};
    }

    NProto::TError DoRead(
        TFastShardContext& ctx,
        const NProto::TReadPagesRequest& request,
        TVector<TPageGroup>* pageGroups)
    {
        const ui64 required = State->QuorumLsn.get();
        const auto devices = State->GetDevices();
        const ui32 count = devices->size();
        const ui32 start = State->Selector.fetch_add(
            1,
            std::memory_order_relaxed);

        NProto::TError lastError = MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "no replica has reached expected lsn " << required);

        for (ui32 j = 0; j < count; ++j) {
            auto& proxy = *(*devices)[(start + j) % count];
            if (proxy.GetLastAckedLsn() < required) {
                continue;
            }

            SILK_DEBUG(
                "sg read at lsn %lu: %s",
                required,
                request.ShortUtf8DebugString().c_str());

            NProto::TReadPagesResponse response;
            auto error = proxy.Read(ctx, request, &response);
            if (!HasError(error)) {
                ExtractPageGroups(response, pageGroups);
                return ShiftToClient(pageGroups);
            }

            lastError = std::move(error);
        }

        return lastError;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStorageGroupPtr CreateQuorumMirroredStorageGroup(
    TStorageGroupConfig config,
    TVector<TStorageDevice> devices,
    ITimerPtr timer)
{
    return std::make_shared<TQuorumMirroredStorageGroup>(
        std::move(config),
        std::move(devices),
        std::move(timer));
}

}   // namespace NCloud::NFastShard
