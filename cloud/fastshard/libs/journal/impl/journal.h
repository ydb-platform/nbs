#pragma once

#include "public.h"

#include <cloud/fastshard/libs/journal/iface/types.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/vector.h>

namespace NCloud::NJournalled {

////////////////////////////////////////////////////////////////////////////////

using TJournalRecords = TVector<TJournalRecord>;

struct TJournalReadResult
{
    // The parts of the requested ranges that the journal does not hold, in
    // the order of the request. They refer to the buffers of the request, and
    // the journal does not write into them.
    TVector<TPageRangeView> MissingRanges;

    // Set when the pages that the journal holds are read into their buffers.
    // Holds the last acked lsn that the pages correspond to.
    NThreading::TFuture<TResultOrError<ui64>> Future;
};

////////////////////////////////////////////////////////////////////////////////

struct IJournal
{
    virtual ~IJournal() = default;

    //
    // Restoring
    //

    // Restores the journal state and returns lsn of the last indexed record.
    // Must be called on the executor thread.
    [[nodiscard]] virtual TResultOrError<ui64> Restore() = 0;

    // Answers with an error the writes that wait for a gap in the chain.
    virtual void Close() = 0;

    //
    // Device API
    //

    // The caller must keep the pages of the record alive until the future is
    // set.
    [[nodiscard]] virtual NThreading::TFuture<NProto::TError> Write(
        TVector<TConstPageRangeView> ranges,
        ui64 lsn,
        ui64 prevLsn) = 0;

    // The buffers must stay valid until the future of the result is set.
    [[nodiscard]] virtual TResultOrError<TJournalReadResult> Read(
        TVector<TPageRangeView> rangeViews) const = 0;

    [[nodiscard]] virtual TResultOrError<TJournalTail> ReadTail(
        ui64 afterLsn,
        ui32 maxRecordCount) const = 0;

    [[nodiscard]] virtual NProto::TError AdvanceLsnLowWatermark(
        ui64 lsnLowWatermark) = 0;

    //
    // Background cleanup
    //

    [[nodiscard]] virtual TResultOrError<TJournalRecords> GetRecordsToFlush(
        ui64 maxAllowedLsn,
        ui64 maxPageCount) const = 0;

    virtual void MarkRecordsAsFlushed(
        ui64 lastFlushedLsn,
        const TVector<TPageRangeRef>& ranges) = 0;

    [[nodiscard]] virtual NProto::TError CleanupFlushedRecords() = 0;

    // Fails the writers of the records that can no longer join the chain and
    // frees their pages. Slow: it walks all records that are not chained yet.
    virtual void CleanupStrandedRecords() = 0;
};

////////////////////////////////////////////////////////////////////////////////

IJournalPtr CreateJournal(
    ILoggingServicePtr logging,
    TExecutorPtr executor,
    IKeyBufferStorePtr metaStore,
    IDevicePageStorePtr dataStore,
    TString deviceUUID,
    ui64 devicePageCount,
    ui32 pageSize);

}   // namespace NCloud::NJournalled
