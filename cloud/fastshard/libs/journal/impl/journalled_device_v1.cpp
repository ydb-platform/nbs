#include "journalled_device_v1.h"

#include <cloud/fastshard/libs/journal/iface/device.h>
#include <cloud/fastshard/libs/journal/iface/journalled_device.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/string/builder.h>

#include <atomic>

namespace NCloud::NJournalled {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TJournalledDeviceV1 final
    : public IJournalledDevice
    , public std::enable_shared_from_this<TJournalledDeviceV1>
{
private:
    const IDevicePtr DataStore;

    std::atomic<ui64> LastLsn = 0;
    std::atomic<ui64> LastAckedLsn = 0;

public:
    explicit TJournalledDeviceV1(IDevicePtr dataStore);

    // IJournalledDevice

    TFuture<NProto::TError> Start() noexcept final;

    TFuture<void> Stop() noexcept final;

    TFuture<NProto::TError> UpdateGeneration(ui32 generation) final;

    TFuture<TResultOrError<ui64>> ReadPages(
        TVector<TPageRangeView> rangeViews) final;

    TFuture<NProto::TError> WriteLogRecord(
        ui32 generation,
        TVector<TConstPageRangeView> ranges,
        ui64 lsn,
        ui64 prevLsn) final;

    TFuture<TResultOrError<TJournalTail>> ReadJournalTail(
        ui64 afterLsn,
        ui32 maxRecordCount) final;

    TFuture<NProto::TError> AdvanceWatermark(
        ui32 generation,
        ui64 lsnLowWatermark) final;

    TFuture<NProto::TError> WritePages(
        ui32 generation,
        TVector<TConstPageRangeView> ranges) final;
};

////////////////////////////////////////////////////////////////////////////////

TJournalledDeviceV1::TJournalledDeviceV1(IDevicePtr dataStore)
    : DataStore(std::move(dataStore))
{}

TFuture<NProto::TError> TJournalledDeviceV1::Start() noexcept
{
    return MakeFuture<NProto::TError>();
}

TFuture<void> TJournalledDeviceV1::Stop() noexcept
{
    return MakeFuture();
}

TFuture<NProto::TError> TJournalledDeviceV1::UpdateGeneration(ui32 generation)
{
    Y_UNUSED(generation);

    return MakeFuture<NProto::TError>();
}

TFuture<TResultOrError<ui64>> TJournalledDeviceV1::ReadPages(
    TVector<TPageRangeView> rangeViews)
{
    return DataStore->ReadPages(std::move(rangeViews))
        .Apply(
            [](const auto& future) -> TResultOrError<ui64>
            {
                const auto& error = future.GetValue();
                if (HasError(error)) {
                    return error;
                }

                return 0;
            });
}

TFuture<NProto::TError> TJournalledDeviceV1::WriteLogRecord(
    ui32 generation,
    TVector<TConstPageRangeView> ranges,
    ui64 lsn,
    ui64 prevLsn)
{
    Y_UNUSED(generation);

    if (lsn <= prevLsn) {
        return MakeFuture(MakeError(
            E_ARGUMENT,
            TStringBuilder() << "invalid lsn: " << lsn
                             << ", must be greater than the prev one: "
                             << prevLsn));
    }

    // TODO(#6956): check PrevLsn against LastLsn; now PrevLsn is always 0

    auto future = DataStore->WritePages(std::move(ranges));

    return future.Apply(
        [self = shared_from_this(), lsn](const auto& future)
        {
            auto error = ExtractResponse(future);
            if (!HasError(error)) {
                self->LastLsn.store(lsn, std::memory_order_relaxed);
            }

            return error;
        });
}

TFuture<TResultOrError<TJournalTail>> TJournalledDeviceV1::ReadJournalTail(
    ui64 afterLsn,
    ui32 maxRecordCount)
{
    Y_UNUSED(afterLsn, maxRecordCount);

    TJournalTail tail{
        .LsnLowWatermark = LastAckedLsn.load(std::memory_order_relaxed)};

    return MakeFuture<TResultOrError<TJournalTail>>(std::move(tail));
}

TFuture<NProto::TError> TJournalledDeviceV1::AdvanceWatermark(
    ui32 generation,
    ui64 lsnLowWatermark)
{
    Y_UNUSED(generation);

    LastAckedLsn.store(lsnLowWatermark, std::memory_order_relaxed);

    return MakeFuture<NProto::TError>();
}

TFuture<NProto::TError> TJournalledDeviceV1::WritePages(
    ui32 generation,
    TVector<TConstPageRangeView> ranges)
{
    Y_UNUSED(generation);

    return DataStore->WritePages(std::move(ranges))
        .Apply([](const auto& future) { return ExtractResponse(future); });
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IJournalledDevicePtr CreateJournalledDeviceV1(IDevicePtr dataStore)
{
    return std::make_shared<TJournalledDeviceV1>(std::move(dataStore));
}

}   // namespace NCloud::NJournalled
