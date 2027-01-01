#include "page_store.h"

#include <silk/fibers/mutex.h>
#include <silk/util/logger.h>

#include <util/generic/scope.h>
#include <util/string/builder.h>

#include <algorithm>
#include <mutex>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TPage
{
    TBuffer Content;

    //
    // Lsn is used for additional correctness checks and for the Committed
    // page it is not strictly equal to commit Lsn but is actually <= it.
    //
    // This happens because when we ReadForLookup we might actually read a
    // version of the page which is newer than the last Lsn for which we
    // already got commit confirmation.
    //
    // For Dirty pages we know the exact Lsn.
    //

    ui64 Lsn = 0;
};

enum class EPageState
{
    NotLoaded,
    Loading,
    Loaded,
};

struct TPageVersions
{
    TPage Committed;
    TVector<TPage> Dirty;
    EPageState State = EPageState::NotLoaded;

    TVector<TPage>::iterator FindDirtyAtLsn(ui64 lsn)
    {
        auto* it = std::lower_bound(
            Dirty.begin(),
            Dirty.end(),
            lsn,
            [] (const TPage& page, ui64 lsn) {
                return page.Lsn < lsn;
            });
        if (it == Dirty.end() || it->Lsn != lsn) {
            return Dirty.end();
        }

        return it;
    }

    [[nodiscard]] ui64 LastLsn() const
    {
        //
        // Lsn check is needed to filter out older versions in case of
        // out-of-order commit acknowledgements.
        //

        if (Dirty && Committed.Lsn < Dirty.back().Lsn) {
            return Dirty.back().Lsn;
        }

        return Committed.Lsn;
    }

    [[nodiscard]] TBuffer LastContent() const
    {
        //
        // Lsn check is needed to filter out older versions in case of
        // out-of-order commit acknowledgements.
        //

        if (Dirty && Committed.Lsn < Dirty.back().Lsn) {
            return Dirty.back().Content;
        }

        return Committed.Content;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPageCache
{
public:
    static constexpr ui64 InvalidPageNo = Max<ui64>();

    class TSlot
    {
    private:
        TPageVersions PV;
        ui64 PageNo = InvalidPageNo;
        bool Accessed = false;
        bool Locked = false;

        friend class TPageCache;

    public:
        TPageVersions& AccessPV()
        {
            return PV;
        }
    };

private:
    ui64 PinnedPageCount = 0;

    struct TCacheState
    {
        using TLookupMap = THashMap<ui64, TSlot*>;
        TLookupMap PageNo2Slot;
        TDeque<TSlot> Slots;
        ui64 ClockHand = 0;
    };

    TCacheState PinnedPages;
    TCacheState Pages;

    TPageStoreStats Stats;

public:
    explicit TPageCache(ui64 maxPages)
    {
        Pages.Slots.resize(maxPages);
    }

public:
    void SetPinnedPageCount(ui64 pageCount)
    {
        if (pageCount < PinnedPageCount) {
            MovePages(
                pageCount,
                PinnedPageCount - pageCount,
                PinnedPages,
                Pages);
        } else if (pageCount > PinnedPageCount) {
            MovePages(
                PinnedPageCount,
                pageCount - PinnedPageCount,
                Pages,
                PinnedPages);
        }

        PinnedPageCount = pageCount;
    }

    TSlot* Find(ui64 pageNo)
    {
        const bool isPinned = pageNo < PinnedPageCount;
        return isPinned ? FindIn(PinnedPages, pageNo) : FindIn(Pages, pageNo);
    }

    NProto::TError Acquire(ui64 pageNo, TSlot** slot)
    {
        const bool isPinned = pageNo < PinnedPageCount;
        NProto::TError error;
        if (isPinned) {
            error = AcquireIn(
                pageNo,
                false /* evictionAllowed */,
                PinnedPages,
                Stats,
                slot);
        } else {
            error = AcquireIn(
                pageNo,
                true /* evictionAllowed */,
                Pages,
                Stats,
                slot);
        }

        if (HasError(error)) {
            return error;
        }

        Stats.CachedPageCount =
            PinnedPages.PageNo2Slot.size() + Pages.PageNo2Slot.size();
        Stats.PinnedPageCount = PinnedPages.PageNo2Slot.size();
        return {};
    }

    static void Lock(TSlot& slot)
    {
        slot.Locked = true;
    }

    static void Unlock(TSlot& slot)
    {
        Y_ABORT_UNLESS(slot.Locked);
        slot.Locked = false;
    }

    NProto::TError Clear()
    {
        auto error = Clear(PinnedPages);
        if (HasError(error)) {
            return error;
        }

        Stats.PinnedPageCount = PinnedPages.PageNo2Slot.size();
        Stats.CachedPageCount =
            PinnedPages.PageNo2Slot.size() + Pages.PageNo2Slot.size();

        error = Clear(Pages);
        if (HasError(error)) {
            return error;
        }

        Stats.CachedPageCount =
            PinnedPages.PageNo2Slot.size() + Pages.PageNo2Slot.size();
        return {};
    }

    [[nodiscard]] TPageStoreStats CollectStats() const
    {
        return Stats;
    }

private:
    static TSlot* FindIn(TCacheState& state, ui64 pageNo)
    {
        auto it = state.PageNo2Slot.find(pageNo);
        if (it == state.PageNo2Slot.end()) {
            return nullptr;
        }

        return it->second;
    }

    static NProto::TError AcquireIn(
        ui64 pageNo,
        bool evictionAllowed,
        TCacheState& state,
        TPageStoreStats& stats,
        TSlot** slot)
    {
        TCacheState::TLookupMap::insert_ctx insertCtx{};
        auto it = state.PageNo2Slot.find(pageNo, insertCtx);
        if (it == state.PageNo2Slot.end()) {
            ++stats.CacheMisses;

            auto error = AcquireSlotIn(
                evictionAllowed,
                state,
                stats,
                slot);
            if (HasError(error)) {
                return error;
            }

            (*slot)->PageNo = pageNo;
            state.PageNo2Slot.insert_direct(
                std::make_pair(pageNo, *slot),
                insertCtx);
        } else {
            ++stats.CacheHits;

            *slot = it->second;
        }

        (*slot)->Accessed = true;
        return {};
    }

    static NProto::TError AcquireSlotIn(
        bool evictionAllowed,
        TCacheState& state,
        TPageStoreStats& stats,
        TSlot** slot)
    {
        for (ui64 i = 0; i < 2 * state.Slots.size(); ++i) {
            const ui64 j = state.ClockHand++ % state.Slots.size();
            auto& s = state.Slots[j];

            if (s.PageNo == InvalidPageNo) {
                Y_ABORT_UNLESS(!s.Locked);
                *slot = &s;
                return {};
            }

            if (!evictionAllowed) {
                continue;
            }

            //
            // Skipping:
            // * the pages that are being read right now (Locked)
            // * the pages with dirty versions
            //

            if (s.Locked || s.PV.Dirty) {
                continue;
            }

            if (!s.Accessed) {
                ++stats.Evictions;

                state.PageNo2Slot.erase(s.PageNo);
                s.PageNo = InvalidPageNo;
                s.PV = {};
                *slot = &s;
                return {};
            }

            s.Accessed = false;
        }

        if (!evictionAllowed) {
            return MakeError(
                E_FAIL,
                TStringBuilder() << "logic error - evictions not allowed"
                    << ", PageNo2Slot.size()=" << state.PageNo2Slot.size()
                    << ", Slots.size()=" << state.Slots.size()
                    << ", ClockHand=" << state.ClockHand);
        }

        return MakeError(E_REJECTED, "could not acquire slot");
    }

    static void MovePages(
        ui64 firstPageNo,
        ui64 pageCount,
        TCacheState& from,
        TCacheState& to)
    {
        ui64 emptySlots = 0;
        for (ui64 i = 0; i < pageCount; ++i) {
            const ui64 pageNo = firstPageNo + i;
            auto it = from.PageNo2Slot.find(pageNo);
            if (it == from.PageNo2Slot.end()) {
                ++emptySlots;
                continue;
            }

            auto& slot = *it->second;

            //
            // Copying this slot to `to`.
            //

            to.Slots.push_back(std::move(slot));
            to.PageNo2Slot[pageNo] = &to.Slots.back();

            //
            // Removing the original from `from`.
            //

            from.PageNo2Slot.erase(it);
            RemoveSlot(from, slot);
        }

        //
        // We still need to make sure that we add the right number of slots into
        // `to` and remove the same number of slots from `from`.
        //

        to.Slots.resize(to.Slots.size() + emptySlots);
        for (ui64 i = from.Slots.size(); i > 0 && emptySlots > 0; --i) {
            auto& s = from.Slots[i - 1];
            if (s.PageNo != InvalidPageNo) {
                continue;
            }

            RemoveSlot(from, s);
            --emptySlots;
        }

        Y_ABORT_UNLESS(
            emptySlots == 0,
            "empty slots left after move: %lu",
            emptySlots);
    }

    static void RemoveSlot(TCacheState& state, TSlot& slot)
    {
        if (&slot != &state.Slots.back()) {
            const ui64 pageNo = state.Slots.back().PageNo;
            auto it = state.PageNo2Slot.find(pageNo);
            Y_ABORT_UNLESS(
                it != state.PageNo2Slot.end(),
                "pageNo not found in from.PageNo2Slot: %lu",
                pageNo);

            slot = std::move(state.Slots.back());
            it->second = &slot;
        }

        state.Slots.pop_back();
    }

    static NProto::TError Clear(TCacheState& state)
    {
        //
        // Check for invalid usage.
        //

        for (auto& [p, s]: state.PageNo2Slot) {
            if (s->PV.Dirty) {
                return MakeError(
                    E_INVALID_STATE,
                    TStringBuilder() << "Dirty page found upon clear: " << p);
            }
        }

        //
        // We're fine, clearing.
        //

        TCacheState::TLookupMap rep;

        for (auto& [p, s]: state.PageNo2Slot) {
            if (s->Locked) {
                rep[p] = s;
                continue;
            }

            *s = {};
        }

        state.PageNo2Slot.swap(rep);
        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPageStore: public IPageStore
{
private:
    IStorageGroupPtr Storage;

private:
    const TPageStoreConfig Config;
    mutable TPageCache PageCache;
    mutable silk::FiberMutex Mutex;

    ui64 LastCommittedLsn = 0;
    ui64 Lsn = 0;
    ui64 LastLinkedLsn = 0;

public:
    TPageStore(IStorageGroupPtr storage, const TPageStoreConfig& config)
        : Storage(std::move(storage))
        , Config(config)
        , PageCache(Config.MaxCachedPageCount)
    {}

public:
    ui64 GetPageSize() const override
    {
        return Config.PageSize;
    }

    ui64 AllocateLsn() override;
    ui64 LinkRecord(ui64 lsn) override;
    void InitLastLsn(ui64 lsn) override;
    void CommitPages(ui64 lsn, const TVector<ui64>& pages) override;
    void RollbackPages(ui64 lsn, const TVector<ui64>& pages) override;
    NProto::TError WritePage(
        ui64 lsn,
        ui64 pageNo,
        TBuffer page,
        TPageGroupMap& logRecord) override;
    NProto::TError ReadPageForLookup(ui64 pageNo, TBuffer* page) const override;
    NProto::TError
    ReadPageForUpdate(ui64 lsn, ui64 pageNo, TBuffer* page) const override;
    NProto::TError ReadPagesForLookup(
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TBuffer>* pages) const override;
    NProto::TError LoadPages(ui64 firstPageNo, ui64 pageCount) const override;
    NProto::TError Clear() override;
    TPageStoreStats CollectStats() const override;
    void SetPinnedPageCount(ui64 pageCount) override;

private:
    NProto::TError DoReadPage(
        TPageCache::TSlot& cacheSlot,
        ui64 lsn,
        ui64 pageNo,
        TBuffer* page) const;

    NProto::TError DoReadPages(
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TBuffer>* pages) const;
};

////////////////////////////////////////////////////////////////////////////////

ui64 TPageStore::AllocateLsn()
{
    std::lock_guard g(Mutex);
    return ++Lsn;
}

ui64 TPageStore::LinkRecord(ui64 lsn)
{
    std::lock_guard g(Mutex);
    Y_ABORT_UNLESS(
        lsn > LastLinkedLsn,
        "lsn %lu is not above the last linked one %lu",
        lsn,
        LastLinkedLsn);

    const ui64 prevLsn = LastLinkedLsn;
    LastLinkedLsn = lsn;
    return prevLsn;
}

void TPageStore::InitLastLsn(ui64 lsn)
{
    std::lock_guard g(Mutex);
    Y_ABORT_UNLESS(
        !Lsn,
        "lsn counter is already initialized: %lu, new value: %lu",
        Lsn,
        lsn);
    LastCommittedLsn = lsn;
    Lsn = lsn;
    LastLinkedLsn = lsn;
}

void TPageStore::CommitPages(ui64 lsn, const TVector<ui64>& pages)
{
    std::lock_guard g(Mutex);
    for (const ui64 pageNo: pages) {
        auto* cacheSlot = PageCache.Find(pageNo);
        if (!cacheSlot) {
            //
            // Already evicted, do nothing.
            //

            continue;
        }

        auto& pv = cacheSlot->AccessPV();

        auto* it = pv.FindDirtyAtLsn(lsn);

        if (lsn <= pv.Committed.Lsn) {
            //
            // We might have received a commit notification for a later log
            // record already - this version has been erased then. Or the page
            // has been loaded after a later log record had been committed -
            // the loaded version includes this one, so this version is
            // obsolete and has to be erased along with the older ones.
            //

            if (it != pv.Dirty.end()) {
                pv.Dirty.erase(it);
            }

            continue;
        }

        //
        // This lsn must be present among the dirty ones because whenever we
        // apply a later commit we update the Committed version as well so we
        // should hit the previous if condition in case of log record commit
        // reordering.
        //

        Y_ABORT_UNLESS(it != pv.Dirty.end());

        //
        // Everything up to this lsn is committed. Reflecting this in the cache.
        //

        pv.Committed = std::move(*it);
        pv.Committed.Lsn = lsn;
        pv.State = EPageState::Loaded;
        pv.Dirty.erase(it);
    }

    LastCommittedLsn = Max(LastCommittedLsn, lsn);
}

void TPageStore::RollbackPages(ui64 lsn, const TVector<ui64>& pages)
{
    std::lock_guard g(Mutex);
    for (const ui64 pageNo: pages) {
        auto* cacheSlot = PageCache.Find(pageNo);
        if (!cacheSlot) {
            //
            // Already evicted, do nothing.
            //

            continue;
        }

        //
        // Commit failed. No later lsn should be marked as committed.
        //

        auto& pv = cacheSlot->AccessPV();

        Y_ABORT_UNLESS(pv.Committed.Lsn < lsn);

        //
        // For the same reason the page must be present among the dirty ones.
        //

        auto* it = pv.FindDirtyAtLsn(lsn);
        Y_ABORT_UNLESS(it != pv.Dirty.end());

        //
        // We'll probably trigger full shard reinit in such cases later but for
        // now let's simply delete the rolled back version.
        //

        pv.Dirty.erase(it);
    }
}

NProto::TError TPageStore::WritePage(
    ui64 lsn,
    ui64 pageNo,
    TBuffer page,
    TPageGroupMap& logRecord)
{
    std::lock_guard g(Mutex);
    TPageCache::TSlot* cacheSlot;
    auto error = PageCache.Acquire(pageNo, &cacheSlot);
    if (HasError(error)) {
        return error;
    }

    AddPage(logRecord, pageNo, page);

    //
    // Updating page cache.
    //

    auto& pv = cacheSlot->AccessPV();
    if (pv.State == EPageState::Loaded) {
        Y_ABORT_UNLESS(
            pv.Committed.Lsn < lsn,
            "p.Committed.Lsn=%lu, lsn=%lu, pageNo=%lu",
            pv.Committed.Lsn,
            lsn,
            pageNo);
    }

    if (pv.Dirty) {
        Y_ABORT_UNLESS(
            pv.Dirty.back().Lsn <= lsn,
            "p.Dirty.back().Lsn=%lu, lsn=%lu, pageNo=%lu",
            pv.Dirty.back().Lsn,
            lsn,
            pageNo);

        if (pv.Dirty.back().Lsn == lsn) {
            pv.Dirty.back().Content = std::move(page);
            return {};
        }
    }

    pv.Dirty.push_back({.Content = std::move(page), .Lsn = lsn});
    return {};
}

NProto::TError TPageStore::Clear()
{
    std::lock_guard g(Mutex);
    return PageCache.Clear();
}

TPageStoreStats TPageStore::CollectStats() const
{
    std::lock_guard g(Mutex);
    return PageCache.CollectStats();
}

void TPageStore::SetPinnedPageCount(ui64 pageCount)
{
    std::lock_guard g(Mutex);
    PageCache.SetPinnedPageCount(pageCount);
}

NProto::TError TPageStore::ReadPageForLookup(ui64 pageNo, TBuffer* page) const
{
    page->Clear();

    TPageCache::TSlot* cacheSlot;
    ui64 lastCommittedLsn = 0;
    {
        std::lock_guard g(Mutex);

        auto error = PageCache.Acquire(pageNo, &cacheSlot);
        if (HasError(error)) {
            return error;
        }

        Y_ABORT_UNLESS(cacheSlot);
        auto& pv = cacheSlot->AccessPV();

        switch (pv.State) {
            case EPageState::NotLoaded: {
                pv.State = EPageState::Loading;
                pv.Committed.Lsn = LastCommittedLsn;
                break;
            }

            case EPageState::Loading: {
                return MakeError(E_REJECTED, TStringBuilder() << "page "
                    << pageNo << " is loading");
            }

            case EPageState::Loaded: {
                *page = pv.Committed.Content;
                return {};
            }
        }

        TPageCache::Lock(*cacheSlot);
        lastCommittedLsn = LastCommittedLsn;
    }

    return DoReadPage(*cacheSlot, lastCommittedLsn, pageNo, page);
}

NProto::TError TPageStore::ReadPageForUpdate(
    ui64 lsn,
    ui64 pageNo,
    TBuffer* page) const
{
    page->Clear();

    TPageCache::TSlot* cacheSlot;
    ui64 lastCommittedLsn = 0;
    {
        std::lock_guard g(Mutex);

        auto error = PageCache.Acquire(pageNo, &cacheSlot);
        if (HasError(error)) {
            return error;
        }

        Y_ABORT_UNLESS(cacheSlot);
        auto& pv = cacheSlot->AccessPV();

        switch (pv.State) {
            case EPageState::NotLoaded: {
                if (pv.Dirty.empty()) {
                    //
                    // Nothing to return, need to load the page.
                    //

                    pv.State = EPageState::Loading;
                    pv.Committed.Lsn = LastCommittedLsn;
                }

                break;
            }

            case EPageState::Loading: {
                return MakeError(E_REJECTED, TStringBuilder() << "page "
                    << pageNo << " is loading");
            }

            case EPageState::Loaded: {
                break;
            }
        }

        if (pv.State != EPageState::Loading) {
            //
            // We should not be trying to work with a page version older
            // than the last dirty one.
            //

            Y_ABORT_UNLESS(
                pv.LastLsn() <= lsn,
                "cachedPage->second.LastLsn()=%lu, lsn=%lu, pageNo=%lu",
                pv.LastLsn(),
                lsn,
                pageNo);

            *page = pv.LastContent();
            return {};
        }

        TPageCache::Lock(*cacheSlot);
        lastCommittedLsn = LastCommittedLsn;
    }

    return DoReadPage(*cacheSlot, lastCommittedLsn, pageNo, page);
}

NProto::TError TPageStore::DoReadPage(
    TPageCache::TSlot& cacheSlot,
    ui64 lsn,
    ui64 pageNo,
    TBuffer* page) const
{
    Y_DEFER
    {
        std::lock_guard g(Mutex);

        //
        // A parallel write may have completed and replaced the Committed page
        // version already - in this case we don't need to do anything.
        // Otherwise we need to update the page.
        //

        auto& pv = cacheSlot.AccessPV();
        if (pv.State != EPageState::Loaded) {
            if (page->Empty()) {
                pv.Committed = {};
                pv.State = EPageState::NotLoaded;
            } else {
                pv.Committed.Content = *page;
                pv.State = EPageState::Loaded;
            }
        }

        TPageCache::Unlock(cacheSlot);
    };

    if (!Storage) {
        return MakeError(E_NOT_FOUND);
    }

    TVector<TPageGroupRef> pageGroupRefs = {{
        .FirstPageNo = pageNo,
        .PageCount = 1,
    }};

    TVector<TPageGroup> pageGroups;

    auto error =
        Storage->ReadPages({} /* headers */, pageGroupRefs, &pageGroups);
    if (HasError(error)) {
        return error;
    }

    if (pageGroups.size() != 1) {
        return MakeError(
            E_BADMSG,
            TStringBuilder() << "lsn=" << lsn << ", pageNo=" << pageNo
                << ", unexpected pg count: " << pageGroups.size());
    }

    auto& rpg = pageGroups[0];
    if (rpg.Content.size() != 1) {
        return MakeError(
            E_BADMSG,
            TStringBuilder() << "lsn=" << lsn << ", pageNo=" << pageNo
                << "unexpected page count: " << rpg.Content.size());
    }

    if (rpg.Content[0].Size() < Config.PageSize) {
        return MakeError(
            E_BADMSG,
            TStringBuilder() << "lsn=" << lsn << ", pageNo=" << pageNo
                << "unexpected page size: " << rpg.Content[0].Size());
    }

    *page = std::move(rpg.Content[0]);
    return {};
}

NProto::TError TPageStore::ReadPagesForLookup(
    const TVector<TPageGroupRef>& pageGroupRefs,
    TVector<TBuffer>* pages) const
{
    pages->clear();

    if (!Storage) {
        //
        // Nothing to batch: an in-memory store reads the pages one by one,
        // see TMemPageStore.
        //

        for (const auto& ref: pageGroupRefs) {
            for (ui64 i = 0; i < ref.PageCount; ++i) {
                auto error = ReadPageForLookup(
                    ref.FirstPageNo + i,
                    &pages->emplace_back());
                if (HasError(error)) {
                    pages->clear();
                    return error;
                }
            }
        }

        return {};
    }

    //
    // The pages which are not cached are marked as loading and get read with
    // one request. The page groups come in the order of the caller, which is
    // not the order of the page numbers, and the storage needs sorted page
    // groups, so the pages to load are sorted by the page number.
    //

    struct TLoad
    {
        ui64 PageNo = 0;
        // The position of the page in pages.
        ui64 Index = 0;
        TPageCache::TSlot* CacheSlot = nullptr;
    };

    TVector<TLoad> loads;
    TVector<TPageGroupRef> loadRefs;
    {
        std::lock_guard g(Mutex);

        NProto::TError error;
        for (const auto& ref: pageGroupRefs) {
            for (ui64 i = 0; i < ref.PageCount; ++i) {
                const ui64 pageNo = ref.FirstPageNo + i;
                auto& page = pages->emplace_back();

                TPageCache::TSlot* cacheSlot = nullptr;
                error = PageCache.Acquire(pageNo, &cacheSlot);
                if (HasError(error)) {
                    break;
                }

                auto& pv = cacheSlot->AccessPV();
                if (pv.State == EPageState::Loaded) {
                    page = pv.Committed.Content;
                    continue;
                }

                //
                // TODO(#6958): ReadData loads the pages without the shard
                // lock, so the Loading state is visible to the other
                // requests: an overlapping cold read is rejected whole, and
                // so are the partial-page writes and the truncate tail
                // zeroing on these pages. Many readers of one cold file get
                // client retries and WARN lines. Wait for the load or read
                // the Loading pages from storage without caching them.
                //

                if (pv.State == EPageState::Loading) {
                    error = MakeError(E_REJECTED, TStringBuilder() << "page "
                        << pageNo << " is loading");
                    break;
                }

                pv.State = EPageState::Loading;
                pv.Committed.Lsn = LastCommittedLsn;
                TPageCache::Lock(*cacheSlot);
                loads.push_back({
                    .PageNo = pageNo,
                    .Index = pages->size() - 1,
                    .CacheSlot = cacheSlot,
                });
            }

            if (HasError(error)) {
                break;
            }
        }

        if (HasError(error)) {
            for (const auto& load: loads) {
                auto& pv = load.CacheSlot->AccessPV();
                pv.Committed = {};
                pv.State = EPageState::NotLoaded;
                TPageCache::Unlock(*load.CacheSlot);
            }

            pages->clear();
            return error;
        }
    }

    if (loads.empty()) {
        return {};
    }

    //
    // A page is marked as loading once, so the page numbers are unique.
    //

    std::sort(
        loads.begin(),
        loads.end(),
        [] (const TLoad& l, const TLoad& r) { return l.PageNo < r.PageNo; });

    for (const auto& load: loads) {
        const bool extendsLastRef = !loadRefs.empty()
            && loadRefs.back().FirstPageNo + loadRefs.back().PageCount
                == load.PageNo;
        if (extendsLastRef) {
            ++loadRefs.back().PageCount;
        } else {
            loadRefs.push_back({.FirstPageNo = load.PageNo, .PageCount = 1});
        }
    }

    TVector<TBuffer> loadedPages;
    auto error = DoReadPages(loadRefs, &loadedPages);

    std::lock_guard g(Mutex);

    for (ui64 i = 0; i < loads.size(); ++i) {
        //
        // A parallel write may have completed and replaced the Committed page
        // version already.
        //

        auto& pv = loads[i].CacheSlot->AccessPV();
        if (pv.State != EPageState::Loaded) {
            if (HasError(error)) {
                pv.Committed = {};
                pv.State = EPageState::NotLoaded;
            } else {
                pv.Committed.Content = loadedPages[i];
                pv.State = EPageState::Loaded;
            }
        }

        TPageCache::Unlock(*loads[i].CacheSlot);

        if (!HasError(error)) {
            (*pages)[loads[i].Index] = std::move(loadedPages[i]);
        }
    }

    if (HasError(error)) {
        pages->clear();
    }

    return error;
}

NProto::TError TPageStore::LoadPages(ui64 firstPageNo, ui64 pageCount) const
{
    if (!Storage) {
        return {};
    }

    TVector<TPageCache::TSlot*> cacheSlots;
    TVector<TPageGroupRef> pageGroupRefs;

    {
        std::lock_guard g(Mutex);

        for (ui64 i = 0; i < pageCount; ++i) {
            const ui64 pageNo = firstPageNo + i;

            TPageCache::TSlot* cacheSlot;
            auto error = PageCache.Acquire(pageNo, &cacheSlot);
            if (HasError(error)) {
                break;
            }

            auto& pv = cacheSlot->AccessPV();
            if (pv.State != EPageState::NotLoaded) {
                continue;
            }

            pv.State = EPageState::Loading;
            pv.Committed.Lsn = LastCommittedLsn;
            TPageCache::Lock(*cacheSlot);
            cacheSlots.push_back(cacheSlot);

            if (pageGroupRefs) {
                auto lastPageNo = pageGroupRefs.back().FirstPageNo +
                                  pageGroupRefs.back().PageCount;
                if (lastPageNo == pageNo) {
                    ++pageGroupRefs.back().PageCount;
                    continue;
                }
            }

            pageGroupRefs.push_back({
                .FirstPageNo = pageNo,
                .PageCount = 1,
            });
        }
    }

    if (!cacheSlots) {
        return {};
    }

    TVector<TBuffer> pages;
    auto error = DoReadPages(pageGroupRefs, &pages);

    std::lock_guard g(Mutex);

    for (ui64 i = 0; i < cacheSlots.size(); ++i) {
        //
        // A parallel write may have completed and replaced the Committed page
        // version already.
        //

        auto& pv = cacheSlots[i]->AccessPV();
        if (pv.State != EPageState::Loaded) {
            if (HasError(error)) {
                pv.Committed = {};
                pv.State = EPageState::NotLoaded;
            } else {
                pv.Committed.Content = std::move(pages[i]);
                pv.State = EPageState::Loaded;
            }
        }

        TPageCache::Unlock(*cacheSlots[i]);
    }

    return error;
}

NProto::TError TPageStore::DoReadPages(
    const TVector<TPageGroupRef>& pageGroupRefs,
    TVector<TBuffer>* pages) const
{
    TVector<TPageGroup> pageGroups;

    auto error =
        Storage->ReadPages({} /* headers */, pageGroupRefs, &pageGroups);
    if (HasError(error)) {
        return error;
    }

    if (pageGroups.size() != pageGroupRefs.size()) {
        return MakeError(
            E_BADMSG,
            TStringBuilder() << "unexpected pg count: " << pageGroups.size()
                << " != " << pageGroupRefs.size());
    }

    ui64 pageCount = 0;
    for (const auto& ref: pageGroupRefs) {
        pageCount += ref.PageCount;
    }
    pages->reserve(pageCount);

    for (ui64 i = 0; i < pageGroups.size(); ++i) {
        auto& pg = pageGroups[i];
        const auto& ref = pageGroupRefs[i];

        if (pg.FirstPageNo != ref.FirstPageNo
            || pg.Content.size() != ref.PageCount)
        {
            return MakeError(
                E_BADMSG,
                TStringBuilder() << "unexpected pg " << pg.FirstPageNo
                    << "+" << pg.Content.size() << " instead of "
                    << ref.FirstPageNo << "+" << ref.PageCount);
        }

        for (ui64 j = 0; j < pg.Content.size(); ++j) {
            if (pg.Content[j].Size() < Config.PageSize) {
                return MakeError(
                    E_BADMSG,
                    TStringBuilder() << "pageNo=" << ref.FirstPageNo + j
                        << ", unexpected page size: "
                        << pg.Content[j].Size());
            }

            pages->push_back(std::move(pg.Content[j]));
        }
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TMemPageStore: public TPageStore
{
public:
    explicit TMemPageStore(const TPageStoreConfig& config)
        : TPageStore(nullptr /* storage */, config)
    {}

    NProto::TError
        ReadPageForUpdate(ui64 lsn, ui64 pageNo, TBuffer* page) const override
    {
        auto error = TPageStore::ReadPageForUpdate(lsn, pageNo, page);
        if (error.GetCode() == E_NOT_FOUND) {
            page->Clear();
            page->Fill(0, GetPageSize());
            return {};
        }

        return error;
    }

    NProto::TError ReadPageForLookup(ui64 pageNo, TBuffer* page) const override
    {
        auto error = TPageStore::ReadPageForLookup(pageNo, page);
        if (error.GetCode() == E_NOT_FOUND) {
            page->Clear();
            page->Fill(0, GetPageSize());
            return {};
        }

        return error;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void AddPage(TPageGroupMap& pageGroups, ui64 pageNo, const TBuffer& page)
{
    //
    // Find the first group that starts after the page. Skip the search when
    // the page is not before the last group: pages are mostly written in
    // ascending order
    //

    const bool afterLastGroup =
        pageGroups.empty() || pageNo >= pageGroups.rbegin()->first;
    auto next =
        afterLastGroup ? pageGroups.end() : pageGroups.upper_bound(pageNo);

    const bool hasNext = next != pageGroups.end();
    const bool hasPrev = next != pageGroups.begin();
    auto prev = hasPrev ? std::prev(next) : pageGroups.end();

    bool merged = false;

    if (hasPrev) {
        auto& content = prev->second;
        const ui64 endPageNo = prev->first + content.size();

        if (pageNo < endPageNo) {
            content[pageNo - prev->first] = page;
            return;
        }

        if (pageNo == endPageNo) {
            content.push_back(page);
            merged = true;
        }
    }

    if (hasNext && !merged && pageNo + 1 == next->first) {
        //
        // Reuse the node of the next group: the new first page changes the
        // key, and the hint puts the node back without a search or an
        // allocation
        //

        const auto hint = std::next(next);
        auto node = pageGroups.extract(next);
        node.key() = pageNo;
        node.mapped().push_front(page);
        next = pageGroups.insert(hint, std::move(node));
        merged = true;
    }

    if (!merged) {
        auto group = pageGroups.emplace_hint(next, pageNo, TDeque<TBuffer>());
        group->second.push_back(page);
        return;
    }

    if (hasPrev && hasNext && prev->first + prev->second.size() == next->first)
    {
        //
        // Join the two groups: the page filled the gap between them. Move
        // the pages of the smaller group into the bigger one, so a join
        // costs as little as possible
        //

        auto& content = prev->second;
        auto& nextContent = next->second;
        if (content.size() < nextContent.size()) {
            for (auto it = content.rbegin(); it != content.rend(); ++it) {
                nextContent.push_front(std::move(*it));
            }
            content = std::move(nextContent);
        } else {
            for (auto& buffer: nextContent) {
                content.push_back(std::move(buffer));
            }
        }

        pageGroups.erase(next);
    }
}

////////////////////////////////////////////////////////////////////////////////

IPageStorePtr CreatePageStore(
    IStorageGroupPtr storage,
    const TPageStoreConfig& config)
{
    return std::make_shared<TPageStore>(std::move(storage), config);
}

IPageStorePtr CreateMemPageStore(const TPageStoreConfig& config)
{
    return std::make_shared<TMemPageStore>(config);
}

}   // namespace NCloud::NFastShard
