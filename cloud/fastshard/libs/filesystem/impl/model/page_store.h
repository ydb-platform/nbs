#pragma once

#include <cloud/fastshard/libs/storage_group/storage_group.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/buffer.h>
#include <util/generic/deque.h>
#include <util/generic/map.h>

#include <memory>

namespace NCloud::NFastShard {

using NCloud::NFastShard::IStorageGroup;
using NCloud::NFastShard::IStorageGroupPtr;
using NCloud::NFastShard::TLsnLink;
using NCloud::NFastShard::TPageGroup;
using NCloud::NFastShard::TPageGroupRef;

////////////////////////////////////////////////////////////////////////////////

using TPageGroupMap = TMap<ui64 /* firstPageNo */, TDeque<TBuffer>>;

// Adds the page to the groups or replaces it if it is already there. Extends
// the group that touches the page. Joins two groups if the page fills the gap
// between them.
void AddPage(TPageGroupMap& pageGroups, ui64 pageNo, const TBuffer& page);

////////////////////////////////////////////////////////////////////////////////

struct TPageStoreStats
{
    ui64 PinnedPageCount = 0;
    ui64 CachedPageCount = 0;
    ui64 CacheHits = 0;
    ui64 CacheMisses = 0;
    ui64 Evictions = 0;
};

////////////////////////////////////////////////////////////////////////////////

class IPageStore
{
public:
    virtual ~IPageStore() = default;

    // Initializes lsn counter
    virtual void InitLastLsn(ui64 lsn) = 0;
    // Allocates next write lsn
    virtual ui64 AllocateLsn() = 0;
    // Exchanges w last successful write lsn
    virtual ui64 LinkRecord(ui64 lsn) = 0;

    [[nodiscard]] virtual ui64 GetPageSize() const = 0;
    virtual void CommitPages(ui64 lsn, const TVector<ui64>& pages) = 0;
    virtual void RollbackPages(ui64 lsn, const TVector<ui64>& pages) = 0;
    [[nodiscard]] virtual NProto::TError WritePage(
        ui64 lsn,
        ui64 pageNo,
        TBuffer page,
        TPageGroupMap& logRecord) = 0;
    [[nodiscard]] virtual NProto::TError
    ReadPageForLookup(ui64 pageNo, TBuffer* page) const = 0;
    [[nodiscard]] virtual NProto::TError
    ReadPageForUpdate(ui64 lsn, ui64 pageNo, TBuffer* page) const = 0;

    /**
     * Reads the committed versions of the pages of the page groups, like
     * ReadPageForLookup does for one page. The cached pages are taken from
     * the cache, the rest are read with one storage request and get cached.
     *
     * @param pageGroupRefs - The page groups. They must not overlap.
     * @param pages - (out) The pages of all the groups, in the order of the
     *  groups.
     * @return - S_OK, E_REJECTED if one of the pages is being loaded by
     *  another reader, or the error of the storage request.
     */
    [[nodiscard]] virtual NProto::TError ReadPagesForLookup(
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TBuffer>* pages) const = 0;

    /**
     * Reads those of the pages [firstPageNo, firstPageNo + pageCount) which
     * are not cached into the cache with one request. Skips the pages for
     * which there is no room in the cache.
     *
     * @param firstPageNo - start of the precharged range.
     * @param pageCount - size of the precharged range.
     * @return - success or storage error or E_BADMSG for the cases when result
     *  validation fails.
     */
    [[nodiscard]] virtual NProto::TError
    LoadPages(ui64 firstPageNo, ui64 pageCount) const = 0;

    /**
     * Drops all cached pages. Only committed pages may be cached at the
     * moment of the call, otherwise an error is returned and all page store
     * contents are dropped.
     *
     * @return - errors out if some of the cached pages are dirty.
     */
    virtual NProto::TError Clear() = 0;

    [[nodiscard]] virtual TPageStoreStats CollectStats() const = 0;

    /**
     * Marks the first N pages as non-evictable.
     *
     * @param pageCount - the N.
     */
    virtual void SetPinnedPageCount(ui64 pageCount) = 0;
};

using IPageStorePtr = std::shared_ptr<IPageStore>;

////////////////////////////////////////////////////////////////////////////////

struct TWriteContext
{
    NProto::TDeviceRequestHeaders Headers;
    TPageGroupMap PageGroups;
    ui64 Lsn = 0;
    ui64 PrevLsn = 0;
    bool PagesCollected = false;
    bool RolledBack = false;
    // Storage page clusters deallocated by the write, see TPageAllocator.
    TVector<ui64> DeallocatedPageClusterIds;

    TLsnLink GetLink() const
    {
        return {
            .Lsn = Lsn,
            .PrevLsn = PrevLsn,
        };
    }

    // Moves the page groups out in the order of their page numbers.
    TVector<TPageGroup> ExtractPageGroups()
    {
        TVector<TPageGroup> pageGroups;
        pageGroups.reserve(PageGroups.size());
        for (auto& [firstPageNo, content]: PageGroups) {
            auto& pg = pageGroups.emplace_back();
            pg.FirstPageNo = firstPageNo;
            pg.Content.assign(
                std::make_move_iterator(content.begin()),
                std::make_move_iterator(content.end()));
        }

        PageGroups.clear();
        return pageGroups;
    }
};

inline TVector<ui64> CollectPages(TWriteContext& writeContext)
{
    TVector<ui64> pages;
    for (const auto& [firstPageNo, content]: writeContext.PageGroups) {
        for (ui64 i = 0; i < content.size(); ++i) {
            pages.push_back(firstPageNo + i);
        }
    }

    writeContext.PagesCollected = true;
    return pages;
}

class TWriteContextGuard
{
private:
    TWriteContext& Context;
    IPageStore& Store;

public:
    TWriteContextGuard(TWriteContext& context, IPageStore& store)
        : Context(context)
        , Store(store)
    {
    }

    ~TWriteContextGuard()
    {
        Rollback();
    }

    // Must be called after shard mutex is taken. Otherwise concurrent shard ops
    // can race and cause PageStore updates which are not Lsn-ordered.
    void Init()
    {
        Context.Lsn = Store.AllocateLsn();
    }

    // Must be called before releasing Init mutex in case of successful
    // operation to chains it for write
    void Link()
    {
        Context.PrevLsn = Store.LinkRecord(Context.Lsn);
    }

    // Should be called explicitly for any pre-commit rollback. This should be
    // done while still holding all the required locks because otherwise a
    // concurrently running operation may read the pages that are never going
    // to be committed.
    void Rollback()
    {
        if (!Context.PagesCollected && !Context.RolledBack) {
            auto pages = CollectPages(Context);
            Store.RollbackPages(Context.Lsn, pages);
            Context.RolledBack = true;
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TPageStoreConfig
{
    ui64 PageSize;
    ui64 MaxCachedPageCount;
};

IPageStorePtr CreatePageStore(
    IStorageGroupPtr storage,
    const TPageStoreConfig& config);
IPageStorePtr CreateMemPageStore(const TPageStoreConfig& config);

}   // namespace NCloud::NFastShard
