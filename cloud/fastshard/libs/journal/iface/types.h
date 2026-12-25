#pragma once

#include <util/generic/array_ref.h>
#include <util/generic/buffer.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

namespace NCloud::NJournalled {

////////////////////////////////////////////////////////////////////////////////

struct TPageRangeRef
{
    ui64 FirstPageNo = 0;
    ui64 PageCount = 0;
};

struct TPageRange
{
    ui64 FirstPageNo = 0;
    TVector<TBuffer> Pages;
};

struct TPageRangeView
{
    ui64 FirstPageNo = 0;
    TVector<TArrayRef<char>> Pages;
};

// Points to the pages to write.
struct TConstPageRangeView
{
    ui64 FirstPageNo = 0;
    TVector<TArrayRef<const char>> Pages;
};

// Resizes |pages| to one buffer of |pageSize| bytes per page of |rangeRefs|
// and returns the views of the buffers, in the order of the refs.
TVector<TPageRangeView> MakePageRangeViews(
    const TVector<TPageRangeRef>& rangeRefs,
    ui32 pageSize,
    TVector<TBuffer>* pages);

TVector<TPageRangeRef> MakePageRangeRefs(
    const TVector<TPageRangeView>& rangeViews);

TVector<TPageRangeRef> MakePageRangeRefs(
    const TVector<TConstPageRangeView>& rangeViews);

////////////////////////////////////////////////////////////////////////////////

struct TJournalRecord
{
    ui64 Lsn = 0;
    ui64 PrevLsn = 0;

    TVector<TPageRange> Ranges;
};

struct TJournalState
{
    ui64 MaxSeenLsn = 0;
    ui64 LsnLowWatermark = 0;
    ui64 LastAckedLsn = 0;
};

struct TJournalTail
{
    ui64 LsnLowWatermark = 0;
    TVector<TJournalRecord> Records;
};

////////////////////////////////////////////////////////////////////////////////

// The views point to the pages of the argument. The argument must live as
// long as the views are used.

TVector<TConstPageRangeView> MakePageRangeViews(
    const TVector<TPageRange>& ranges);

}   // namespace NCloud::NJournalled
