#pragma once

#include <cloud/storage/core/libs/common/error.h>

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

// Resizes |pages| to one buffer of |pageSize| bytes per page of |rangeRefs|
// and returns the views of the buffers, in the order of the refs.
TVector<TPageRangeView> MakePageRangeViews(
    const TVector<TPageRangeRef>& rangeRefs,
    ui32 pageSize,
    TVector<TBuffer>* pages);

TVector<TPageRangeRef> MakePageRangeRefs(
    const TVector<TPageRangeView>& rangeViews);

// Copies |pages| into the buffers of |rangeViews|, one page per buffer, in
// the order of the views. A page that is shorter than its buffer is padded
// with zeroes.
NProto::TError CopyPages(
    const TVector<TBuffer>& pages,
    const TVector<TPageRangeView>& rangeViews);

////////////////////////////////////////////////////////////////////////////////

struct TJournalRecord
{
    ui64 Lsn = 0;
    ui64 PrevLsn = 0;

    TVector<TPageRange> Ranges;
};

struct TJournalTail
{
    ui64 LsnLowWatermark = 0;
    TVector<TJournalRecord> Records;
};

}   // namespace NCloud::NJournalled
