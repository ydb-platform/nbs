#pragma once

#include "public.h"

#include "types.h"

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/vector.h>

namespace NCloud::NJournalled {

////////////////////////////////////////////////////////////////////////////////

struct IJournalledDevice
{
    virtual ~IJournalledDevice() = default;

    [[nodiscard]] virtual auto Start() noexcept
        -> NThreading::TFuture<NProto::TError> = 0;

    [[nodiscard]] virtual NThreading::TFuture<void> Stop() noexcept = 0;

    // Sets the generation of the client that owns the device. Waits for the
    // running write requests first. After that, a write request with another
    // generation is rejected. The generation can only grow.
    [[nodiscard]] virtual NThreading::TFuture<NProto::TError> UpdateGeneration(
        ui32 generation) = 0;

    // Returns the last acked lsn that the pages correspond to.
    // The buffers must stay valid until the returned future is set.
    [[nodiscard]] virtual NThreading::TFuture<TResultOrError<ui64>> ReadPages(
        TVector<TPageRangeView> rangeViews) = 0;

    // The caller must keep the pages of the record alive until the future is
    // set.
    [[nodiscard]] virtual NThreading::TFuture<NProto::TError> WriteLogRecord(
        ui32 generation,
        TVector<TConstPageRangeView> ranges,
        ui64 lsn,
        ui64 prevLsn) = 0;

    [[nodiscard]] virtual auto ReadJournalTail(
        ui64 afterLsn,
        ui32 maxRecordCount)
        -> NThreading::TFuture<TResultOrError<TJournalTail>> = 0;

    [[nodiscard]] virtual NThreading::TFuture<NProto::TError> AdvanceWatermark(
        ui32 generation,
        ui64 lsnLowWatermark) = 0;

    // Writes the pages right to the data area, past the journal. The caller
    // must not read or write the same pages at the same time, and must keep
    // the pages alive until the future is set.
    [[nodiscard]] virtual NThreading::TFuture<NProto::TError> WritePages(
        ui32 generation,
        TVector<TConstPageRangeView> ranges) = 0;
};

////////////////////////////////////////////////////////////////////////////////

IJournalledDevicePtr CreateJournalledDeviceStub();

}   // namespace NCloud::NJournalled
