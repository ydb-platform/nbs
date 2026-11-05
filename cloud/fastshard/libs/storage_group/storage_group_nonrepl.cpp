#include "storage_group_nonrepl.h"

#include "storage_group_helpers.h"
#include "storage_group_impl.h"
#include "storage_group_inflight.h"
#include "storage_group_proxy.h"

#include <cloud/fastshard/libs/common/context.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/util/logger.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>

#include <memory>
#include <utility>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 NonReplicatedGroupMarker = 0;

class TNonReplicatedStorageGroup final: public IStorageGroup
{
private:
    TGroupStatePtr State;

public:
    TNonReplicatedStorageGroup(
            TStorageGroupConfig config,
            TStorageDevice device,
            ITimerPtr timer)
        : State(std::make_shared<TGroupState>(
              std::move(config),
              std::move(timer)))
    {
        State->Proxies.push_back(std::make_shared<TDeviceProxy>(
            std::move(device),
            State->Config,
            State->Timer));
    }

    TResultOrError<ui64> Init(ui64 generation) override
    {
        State->Generation = generation;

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
        ReleaseDevices(*State);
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
        auto request = MakeWriteLogRecordRequest(
            std::move(headers),
            pageGroups,
            link);
        if (auto error = ShiftToDevice(request); HasError(error)) {
            return error;
        }

        SILK_DEBUG("nrg write: %s", DebugMessage(request).c_str());
        TInflightRequest op(State->RequestId++);
        if (auto error = State->InflightTracker.Add(op); HasError(error)) {
            return error;
        }

        auto error = State->Proxies[0]->Write(op.Ctx, request);
        if (!HasError(error)) {
            State->QuorumLsn.advance(link.Lsn);
            State->LowWatermarkLsn.advance(link.Lsn);
        } else if (op.Ctx.Cancel.isSet()) {
            error = MakeError(E_REJECTED, "write cancelled");
        } else {
            State->Health.Fail(error);
            error = State->Health.GetError();
        }

        State->InflightTracker.Remove(op);
        return error;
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

        SILK_DEBUG("nrg read: %s", request.ShortUtf8DebugString().c_str());
        NProto::TReadPagesResponse response;
        auto error = State->Proxies[0]->Read(op.Ctx, request, &response);
        State->InflightTracker.Remove(op);
        if (HasError(error)) {
            return error;
        }

        ExtractPageGroups(response, pageGroups);
        return ShiftToClient(pageGroups);
    }

private:
    TResultOrError<ui64> DoInit(TFastShardContext& ctx)
    {
        auto error = AcquireDevices(ctx, *State);
        if (HasError(error)) {
            return error;
        }

        error = StartRenewSessionsLoop(State);
        if (HasError(error)) {
            return error;
        }

        error = ValidateDevices(ctx, *State, NonReplicatedGroupMarker);
        if (HasError(error)) {
            return error;
        }

        if (ctx.Cancel.isSet()) {
            return MakeError(E_REJECTED, "storage group is shutting down");
        }

        const ui64 lastLsn = State->Proxies[0]->GetLastAckedLsn();
        State->QuorumLsn.advance(lastLsn);
        State->LowWatermarkLsn.advance(lastLsn);

        error = StartLowWatermarkLoop(State);
        if (HasError(error)) {
            return error;
        }

        State->Initialized = true;
        return State->QuorumLsn.get();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStorageGroupPtr CreateNonReplicatedStorageGroup(
    TStorageGroupConfig config,
    TStorageDevice device,
    ITimerPtr timer)
{
    return std::make_shared<TNonReplicatedStorageGroup>(
        std::move(config),
        std::move(device),
        std::move(timer));
}

}   // namespace NCloud::NFastShard
