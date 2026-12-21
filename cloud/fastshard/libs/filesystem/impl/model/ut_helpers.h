#pragma once

#include <cloud/fastshard/libs/storage_group/storage_group.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

inline ui64 PageCountOf(const TPageGroup& pageGroup)
{
    return pageGroup.Content.size();
}

inline ui64 PageCountOf(const TPageGroupRef& pageGroupRef)
{
    return pageGroupRef.PageCount;
}

/**
 * Checks that the page groups of a storage request are sorted by page number
 * and do not intersect. The journal rejects the requests which do not meet
 * this, so the storage groups of the tests do it too.
 */
template <typename T>
NProto::TError CheckPageGroupOrder(const TVector<T>& pageGroups)
{
    ui64 prevFirstPageNo = 0;
    ui64 prevEnd = 0;

    for (ui64 i = 0; i < pageGroups.size(); ++i) {
        const ui64 firstPageNo = pageGroups[i].FirstPageNo;
        const ui64 pageCount = PageCountOf(pageGroups[i]);

        if (firstPageNo < prevEnd) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "page group #" << i << " " << firstPageNo << "x"
                    << pageCount << " of " << pageGroups.size()
                    << " starts before the end of the previous one "
                    << prevFirstPageNo << "x" << (prevEnd - prevFirstPageNo)
                    << ": the page groups are not sorted or intersect");
        }

        prevFirstPageNo = firstPageNo;
        prevEnd = firstPageNo + pageCount;
    }

    return {};
}

}   // namespace NCloud::NFastShard
