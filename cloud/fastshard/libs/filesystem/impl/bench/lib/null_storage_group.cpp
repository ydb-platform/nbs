#include "null_storage_group.h"

#include <cloud/fastshard/libs/sn/testlib/delay_policy.h>

#include <silk/fibers/fiber.h>

namespace NCloud::NFastShard {

using NCloud::NFastShard::CreateLognormalDelayPolicy;
using NCloud::NFastShard::IDelayPolicyPtr;
using NCloud::NFastShard::IStorageGroup;
using NCloud::NFastShard::TLsnLink;
using NCloud::NFastShard::TPageGroup;
using NCloud::NFastShard::TPageGroupRef;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration UnitDelay = TDuration::Seconds(1);

//
// Standard deviation of the delays relative to their mean.
//

constexpr double DelayStdDevShare = 0.1;

////////////////////////////////////////////////////////////////////////////////

class TNullStorageGroup final: public IStorageGroup
{
private:
    const TLatencyModel ReadLatency;
    const TLatencyModel WriteLatency;
    const ui32 PageSize;

    //
    // Samples the delay relative to the mean: a lognormal variable
    // multiplied by a constant stays lognormal with the same ratio of the
    // standard deviation to the mean.
    //

    const IDelayPolicyPtr UnitDelayPolicy =
        CreateLognormalDelayPolicy(UnitDelay, UnitDelay * DelayStdDevShare);

public:
    TNullStorageGroup(
        TLatencyModel readLatency,
        TLatencyModel writeLatency,
        ui32 pageSize)
        : ReadLatency(readLatency)
        , WriteLatency(writeLatency)
        , PageSize(pageSize)
    {}

    TResultOrError<ui64> Init(ui64 generation) override
    {
        Y_UNUSED(generation);

        Wait(ReadLatency, 0 /* blockCount */);
        return {0};
    }

    void TearDown() override
    {
        Wait(WriteLatency, 0 /* blockCount */);
    }

    NCloud::NProto::TError WriteLogRecord(
        NCloud::NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override
    {
        Y_UNUSED(headers, link);

        ui64 byteCount = 0;
        for (const auto& pg: pageGroups) {
            for (const auto& page: pg.Content) {
                byteCount += page.Size();
            }
        }

        Wait(WriteLatency, byteCount / PageSize);
        return {};
    }

    NCloud::NProto::TError ReadPages(
        NCloud::NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override
    {
        Y_UNUSED(headers);

        ui64 blockCount = 0;
        for (const auto& ref: pageGroupRefs) {
            blockCount += ref.PageCount;
        }

        Wait(ReadLatency, blockCount);

        //
        // Nothing is ever stored, so every read observes zero-filled
        // pages - the same thing a real group returns for untouched
        // storage.
        //

        pageGroups->clear();
        for (const auto& ref: pageGroupRefs) {
            auto& pg = pageGroups->emplace_back();
            pg.FirstPageNo = ref.FirstPageNo;
            for (ui64 i = 0; i < ref.PageCount; ++i) {
                pg.Content.emplace_back().Fill(0, PageSize);
            }
        }

        return {};
    }

    TResultOrError<EDeviceReplicationState> MigrateDevice(
        const TString& sourceUUID,
        TStorageDevice target) override
    {
        Y_UNUSED(sourceUUID, target);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    NCloud::NProto::TError CompleteMigration(
        const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    NCloud::NProto::TError AbortMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(E_NOT_IMPLEMENTED);
    }

private:
    void Wait(const TLatencyModel& latency, ui64 blockCount)
    {
        const TDuration mean = latency.Base + latency.PerBlock * blockCount;
        const TDuration sample = UnitDelayPolicy->NextDelay();
        const TDuration delay =
            mean * (sample.SecondsFloat() / UnitDelay.SecondsFloat());
        if (delay) {
            silk::FiberScheduler::sleep(delay.NanoSeconds());
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NCloud::NFastShard::IStorageGroupPtr CreateNullStorageGroup(
    TLatencyModel readLatency,
    TLatencyModel writeLatency,
    ui32 pageSize)
{
    return std::make_shared<TNullStorageGroup>(
        readLatency,
        writeLatency,
        pageSize);
}

}   // namespace NCloud::NFastShard
