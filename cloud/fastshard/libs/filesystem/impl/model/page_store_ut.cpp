#include <cloud/fastshard/libs/filesystem/impl/model/page_store.h>
#include <cloud/fastshard/libs/filesystem/impl/model/ut_helpers.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/string/cast.h>

#include <gtest/gtest.h>

#include <functional>
#include <random>

using namespace NCloud;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 PageSize = 16;
constexpr ui64 PinnedPageCount = 128;
constexpr ui64 MaxCachedPageCount = 1024;
constexpr ui64 DefaultPageCount = 2048;
constexpr ui64 P = 1;
constexpr ui64 Q = 2;

TBuffer MakePage(char c)
{
    TBuffer page;
    page.Fill(c, PageSize);
    return page;
}

////////////////////////////////////////////////////////////////////////////////

// Describes the page groups as "firstPageNo:pages", one letter per page.
TString Describe(const TPageGroupMap& pageGroups)
{
    TString result;
    for (const auto& [firstPageNo, content]: pageGroups) {
        if (result) {
            result += ' ';
        }
        result += ToString(firstPageNo) + ':';
        for (const auto& page: content) {
            EXPECT_EQ(PageSize, page.Size());
            result += page.Data()[0];
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

struct TTestStorageGroup: IStorageGroup
{
    // The pages applied to the storage by the log records.
    THashMap<ui64, char> Pages;
    ui32 ReadCount = 0;
    NProto::TError ReadError;
    // Called once after the pages are read, while the page store is still
    // loading them.
    std::function<void()> OnRead;

    TResultOrError<ui64> Init(ui64 generation) override
    {
        Y_UNUSED(generation);

        return 0;
    }

    void TearDown() override
    {}

    NProto::TError WriteLogRecord(
        NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override
    {
        Y_UNUSED(headers, pageGroups, link);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    NProto::TError ReadPages(
        NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override
    {
        Y_UNUSED(headers);

        ++ReadCount;
        if (HasError(ReadError)) {
            return std::exchange(ReadError, {});
        }

        //
        // The journal rejects the page ranges which are not sorted.
        //

        auto error = CheckPageGroupOrder(pageGroupRefs);
        if (HasError(error)) {
            return error;
        }

        for (const auto& ref: pageGroupRefs) {
            auto& pg = pageGroups->emplace_back();
            pg.FirstPageNo = ref.FirstPageNo;
            for (ui64 i = 0; i < ref.PageCount; ++i) {
                const auto* c = Pages.FindPtr(ref.FirstPageNo + i);
                pg.Content.push_back(MakePage(c ? *c : '0'));
            }
        }

        if (auto onRead = std::exchange(OnRead, {})) {
            onRead();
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

    NProto::TError CompleteMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    NProto::TError AbortMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(E_NOT_IMPLEMENTED);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TEnv
{
    std::shared_ptr<TTestStorageGroup> Storage =
        std::make_shared<TTestStorageGroup>();
    IPageStorePtr Store = CreatePageStore(
        Storage,
        {
            .PageSize = PageSize,
            .MaxCachedPageCount = MaxCachedPageCount,
        });
    TPageGroupMap LogRecord;

    TEnv()
    {
        Store->SetPinnedPageCount(PinnedPageCount);
    }

    [[nodiscard]] TVector<TPageGroup> GetPageGroups() const
    {
        TVector<TPageGroup> pageGroups;
        for (const auto& [firstPageNo, content]: LogRecord) {
            auto& pg = pageGroups.emplace_back();
            pg.FirstPageNo = firstPageNo;
            pg.Content.assign(content.begin(), content.end());
        }
        return pageGroups;
    }

    void Write(ui64 lsn, ui64 pageNo, char c)
    {
        auto error = Store->WritePage(lsn, pageNo, MakePage(c), LogRecord);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    }

    [[nodiscard]] TResultOrError<char> Lookup(ui64 pageNo) const
    {
        TBuffer page;
        auto error = Store->ReadPageForLookup(pageNo, &page);
        if (HasError(error)) {
            return error;
        }
        return page.Data()[0];
    }

    [[nodiscard]] TResultOrError<char> Update(ui64 lsn, ui64 pageNo) const
    {
        TBuffer page;
        auto error = Store->ReadPageForUpdate(lsn, pageNo, &page);
        if (HasError(error)) {
            return error;
        }
        return page.Data()[0];
    }
};

void Fill(TEnv& env)
{
    for (ui64 pageNo = 0; pageNo < DefaultPageCount; ++pageNo) {
        env.Storage->Pages[pageNo] = 'a' + pageNo % ('z' - 'a' + 1);
    }
}

#define ASSERT_PAGE(expected, actual)                                          \
    {                                                                          \
        auto result = actual;                                                  \
        ASSERT_FALSE(HasError(result)) << FormatError(result.GetError());      \
        ASSERT_EQ(expected, result.GetResult());                               \
    }                                                                          \
// ASSERT_PAGE

#define ASSERT_REJECTED(actual)                                                \
    ASSERT_EQ(E_REJECTED, (actual).GetError().GetCode())                       \
// ASSERT_REJECTED

#define ASSERT_OK(error)                                                       \
    ASSERT_FALSE(HasError(error)) << FormatError(error);                       \
// ASSERT_OK

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(AddPageTest, ShouldAddPagesInAscendingOrder)
{
    TPageGroupMap pageGroups;

    AddPage(pageGroups, 5, MakePage('a'));
    ASSERT_EQ("5:a", Describe(pageGroups));

    AddPage(pageGroups, 6, MakePage('b'));
    AddPage(pageGroups, 7, MakePage('c'));
    ASSERT_EQ("5:abc", Describe(pageGroups));

    AddPage(pageGroups, 9, MakePage('d'));
    AddPage(pageGroups, 10, MakePage('e'));
    ASSERT_EQ("5:abc 9:de", Describe(pageGroups));
}

TEST(AddPageTest, ShouldAddPagesInDescendingOrder)
{
    TPageGroupMap pageGroups;

    AddPage(pageGroups, 10, MakePage('a'));
    AddPage(pageGroups, 9, MakePage('b'));
    AddPage(pageGroups, 8, MakePage('c'));
    ASSERT_EQ("8:cba", Describe(pageGroups));

    AddPage(pageGroups, 6, MakePage('d'));
    AddPage(pageGroups, 5, MakePage('e'));
    ASSERT_EQ("5:ed 8:cba", Describe(pageGroups));

    AddPage(pageGroups, 0, MakePage('f'));
    ASSERT_EQ("0:f 5:ed 8:cba", Describe(pageGroups));
}

TEST(AddPageTest, ShouldKeepSeparateGroupsSorted)
{
    TPageGroupMap pageGroups;

    AddPage(pageGroups, 10, MakePage('a'));
    AddPage(pageGroups, 30, MakePage('b'));
    AddPage(pageGroups, 20, MakePage('c'));
    AddPage(pageGroups, 0, MakePage('d'));
    AddPage(pageGroups, 40, MakePage('e'));
    ASSERT_EQ("0:d 10:a 20:c 30:b 40:e", Describe(pageGroups));

    //
    // Extend the groups in the middle to both sides: the other groups must
    // stay as they are
    //

    AddPage(pageGroups, 21, MakePage('f'));
    AddPage(pageGroups, 19, MakePage('g'));
    AddPage(pageGroups, 29, MakePage('h'));
    ASSERT_EQ("0:d 10:a 19:gcf 29:hb 40:e", Describe(pageGroups));
}

TEST(AddPageTest, ShouldReplacePage)
{
    TPageGroupMap pageGroups;

    AddPage(pageGroups, 5, MakePage('a'));
    AddPage(pageGroups, 6, MakePage('b'));
    AddPage(pageGroups, 7, MakePage('c'));
    AddPage(pageGroups, 9, MakePage('d'));

    AddPage(pageGroups, 5, MakePage('x'));
    ASSERT_EQ("5:xbc 9:d", Describe(pageGroups));

    AddPage(pageGroups, 6, MakePage('y'));
    ASSERT_EQ("5:xyc 9:d", Describe(pageGroups));

    AddPage(pageGroups, 7, MakePage('z'));
    ASSERT_EQ("5:xyz 9:d", Describe(pageGroups));

    AddPage(pageGroups, 9, MakePage('w'));
    ASSERT_EQ("5:xyz 9:w", Describe(pageGroups));
}

TEST(AddPageTest, ShouldJoinGroups)
{
    //
    // Check all three cases: the left group is smaller, the right group is
    // smaller, the groups have the same size
    //

    {
        TPageGroupMap pageGroups;
        AddPage(pageGroups, 1, MakePage('a'));
        AddPage(pageGroups, 3, MakePage('b'));
        AddPage(pageGroups, 4, MakePage('c'));
        AddPage(pageGroups, 5, MakePage('d'));
        AddPage(pageGroups, 9, MakePage('e'));

        AddPage(pageGroups, 2, MakePage('x'));
        ASSERT_EQ("1:axbcd 9:e", Describe(pageGroups));
    }

    {
        TPageGroupMap pageGroups;
        AddPage(pageGroups, 1, MakePage('a'));
        AddPage(pageGroups, 2, MakePage('b'));
        AddPage(pageGroups, 3, MakePage('c'));
        AddPage(pageGroups, 5, MakePage('d'));
        AddPage(pageGroups, 9, MakePage('e'));

        AddPage(pageGroups, 4, MakePage('x'));
        ASSERT_EQ("1:abcxd 9:e", Describe(pageGroups));
    }

    {
        TPageGroupMap pageGroups;
        AddPage(pageGroups, 1, MakePage('a'));
        AddPage(pageGroups, 2, MakePage('b'));
        AddPage(pageGroups, 4, MakePage('c'));
        AddPage(pageGroups, 5, MakePage('d'));

        AddPage(pageGroups, 3, MakePage('x'));
        ASSERT_EQ("1:abxcd", Describe(pageGroups));

        //
        // Check that the joined group still grows to both sides
        //

        AddPage(pageGroups, 0, MakePage('y'));
        AddPage(pageGroups, 6, MakePage('z'));
        ASSERT_EQ("0:yabxcdz", Describe(pageGroups));
    }
}

TEST(AddPageTest, ShouldMatchPerPageModelForRandomWrites)
{
    constexpr ui64 PageCount = 64;
    constexpr ui64 WriteCount = 2000;

    std::mt19937 rng(42);

    for (ui64 round = 0; round < 20; ++round) {
        TPageGroupMap pageGroups;
        TMap<ui64, char> model;

        for (ui64 i = 0; i < WriteCount; ++i) {
            const ui64 pageNo = rng() % PageCount;
            const char c = static_cast<char>('a' + rng() % 26);
            AddPage(pageGroups, pageNo, MakePage(c));
            model[pageNo] = c;

            //
            // Build the expected groups from the model: a new group starts
            // at every page that has no page right before it
            //

            TString expected;
            ui64 nextPageNo = 0;
            for (const auto& [modelPageNo, modelChar]: model) {
                if (!expected || modelPageNo != nextPageNo) {
                    if (expected) {
                        expected += ' ';
                    }
                    expected += ToString(modelPageNo) + ':';
                }
                expected += modelChar;
                nextPageNo = modelPageNo + 1;
            }

            ASSERT_EQ(expected, Describe(pageGroups));
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(PageStoreTest, ShouldLoadPageOnce)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';
    env.Storage->Pages[Q] = 'x';

    ASSERT_PAGE('a', env.Update(1, P));
    ASSERT_PAGE('a', env.Lookup(P));
    ASSERT_EQ(1U, env.Storage->ReadCount);

    ASSERT_PAGE('x', env.Lookup(Q));
    ASSERT_PAGE('x', env.Update(1, Q));
    ASSERT_EQ(2U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldReturnLastDirtyVersionForUpdate)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';
    ASSERT_PAGE('a', env.Lookup(P));

    //
    // Lookup sees the committed version only, update sees the last dirty one.
    //

    env.Write(1, P, 'b');
    env.Write(2, P, 'c');
    ASSERT_PAGE('a', env.Lookup(P));
    ASSERT_PAGE('c', env.Update(2, P));

    env.Store->CommitPages(1, {P});
    ASSERT_PAGE('b', env.Lookup(P));
    ASSERT_PAGE('c', env.Update(3, P));

    env.Store->CommitPages(2, {P});
    ASSERT_PAGE('c', env.Lookup(P));
    ASSERT_PAGE('c', env.Update(3, P));
    ASSERT_EQ(1U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldOverwriteDirtyVersionAtSameLsn)
{
    TEnv env;

    env.Write(1, P, 'b');
    env.Write(1, P, 'c');
    env.Write(1, P + 1, 'd');
    env.Write(1, P + 3, 'e');
    ASSERT_PAGE('c', env.Update(1, P));

    ASSERT_EQ(2U, env.LogRecord.size());
    ASSERT_EQ(P, env.GetPageGroups()[0].FirstPageNo);
    ASSERT_EQ(2U, env.GetPageGroups()[0].Content.size());
    ASSERT_EQ('c', env.GetPageGroups()[0].Content[0].Data()[0]);
    ASSERT_EQ(P + 3, env.GetPageGroups()[1].FirstPageNo);

    env.Store->CommitPages(1, {P, P + 1, P + 3});
    ASSERT_PAGE('c', env.Lookup(P));
    ASSERT_EQ(0U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldKeepPageGroupsSortedAndMerged)
{
    TEnv env;

    env.Write(1, 10, 'a');
    env.Write(1, 4, 'b');
    env.Write(1, 7, 'c');
    env.Write(1, 20, 'd');

    ASSERT_EQ(4U, env.LogRecord.size());
    ASSERT_EQ(4U, env.GetPageGroups()[0].FirstPageNo);
    ASSERT_EQ(7U, env.GetPageGroups()[1].FirstPageNo);
    ASSERT_EQ(10U, env.GetPageGroups()[2].FirstPageNo);
    ASSERT_EQ(20U, env.GetPageGroups()[3].FirstPageNo);

    //
    // Page 9 extends the group of page 10 backwards, page 5 extends the group
    // of page 4, page 8 joins the groups of pages 7 and 9, page 6 joins the
    // groups of pages 4 and 7.
    //

    env.Write(1, 9, 'e');
    env.Write(1, 5, 'f');
    env.Write(1, 8, 'g');
    ASSERT_EQ(3U, env.LogRecord.size());

    env.Write(1, 6, 'h');
    env.Write(1, 7, 'i');

    ASSERT_EQ(2U, env.LogRecord.size());
    ASSERT_EQ(4U, env.GetPageGroups()[0].FirstPageNo);
    ASSERT_EQ(20U, env.GetPageGroups()[1].FirstPageNo);
    ASSERT_EQ(1U, env.GetPageGroups()[1].Content.size());

    const TString expected = "bfhigea";
    ASSERT_EQ(expected.size(), env.GetPageGroups()[0].Content.size());
    for (ui64 i = 0; i < expected.size(); ++i) {
        ASSERT_EQ(expected[i], env.GetPageGroups()[0].Content[i].Data()[0]);
    }
}

TEST(PageStoreTest, ShouldNotLoadPageWithDirtyVersionForUpdate)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';

    env.Write(1, P, 'b');
    ASSERT_PAGE('b', env.Update(1, P));
    ASSERT_EQ(0U, env.Storage->ReadCount);

    //
    // Lookup loads the committed version.
    //

    ASSERT_PAGE('a', env.Lookup(P));
    ASSERT_PAGE('b', env.Update(2, P));
    ASSERT_EQ(1U, env.Storage->ReadCount);

    env.Store->CommitPages(1, {P});
    ASSERT_PAGE('b', env.Lookup(P));
}

TEST(PageStoreTest, ShouldRollbackDirtyVersion)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';
    ASSERT_PAGE('a', env.Lookup(P));

    env.Write(1, P, 'b');
    env.Write(2, P, 'c');
    env.Store->RollbackPages(2, {P});
    ASSERT_PAGE('b', env.Update(3, P));

    env.Store->RollbackPages(1, {P});
    ASSERT_PAGE('a', env.Update(3, P));
    ASSERT_PAGE('a', env.Lookup(P));
    ASSERT_OK(env.Store->Clear());
}

TEST(PageStoreTest, ShouldHandleReorderedCommits)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';
    ASSERT_PAGE('a', env.Lookup(P));

    env.Write(1, P, 'b');
    env.Write(2, P, 'c');

    //
    // The later commit covers the earlier one.
    //

    env.Store->CommitPages(2, {P});
    ASSERT_PAGE('c', env.Lookup(P));

    env.Store->CommitPages(1, {P});
    ASSERT_PAGE('c', env.Lookup(P));
    ASSERT_PAGE('c', env.Update(3, P));
    ASSERT_OK(env.Store->Clear());
}

TEST(PageStoreTest, ShouldRejectReadsWhileLoading)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';

    env.Storage->OnRead = [&] {
        ASSERT_REJECTED(env.Lookup(P));
        ASSERT_REJECTED(env.Update(1, P));
    };
    ASSERT_PAGE('a', env.Lookup(P));

    //
    // A failed load is retried by the next read.
    //

    env.Storage->ReadError = MakeError(E_IO);
    ASSERT_EQ(E_IO, env.Lookup(Q).GetError().GetCode());
    ASSERT_PAGE('0', env.Update(1, Q));
    ASSERT_EQ(3U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldNotOverwriteVersionCommittedWhileLoading)
{
    TEnv env;
    env.Storage->Pages[P] = 'a';
    env.Write(1, P, 'b');

    //
    // The page is loaded before the log record is applied to the storage and
    // the commit arrives while the page is being loaded.
    //

    env.Storage->OnRead = [&] {
        env.Storage->Pages[P] = 'b';
        env.Store->CommitPages(1, {P});
    };
    ASSERT_PAGE('a', env.Lookup(P));

    ASSERT_PAGE('b', env.Lookup(P));
    ASSERT_PAGE('b', env.Update(2, P));
    ASSERT_EQ(1U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldDropDirtyVersionIncludedInLoadedOne)
{
    TEnv env;
    env.Store->InitLastLsn(10);

    env.Write(11, P, 'b');
    env.Write(12, Q, 'x');
    env.Storage->Pages[P] = 'b';
    env.Storage->Pages[Q] = 'x';

    //
    // Lsn 12 is committed before lsn 11 - the page loaded after that includes
    // lsn 11 and the commit of lsn 11 has nothing to apply.
    //

    env.Store->CommitPages(12, {Q});
    ASSERT_PAGE('b', env.Lookup(P));
    ASSERT_PAGE('b', env.Update(13, P));

    env.Store->CommitPages(11, {P});
    ASSERT_PAGE('b', env.Lookup(P));
    ASSERT_PAGE('b', env.Update(13, P));
    ASSERT_EQ(1U, env.Storage->ReadCount);

    //
    // No dirty versions are left.
    //

    ASSERT_OK(env.Store->Clear());
    ASSERT_PAGE('b', env.Lookup(P));
    ASSERT_EQ(2U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldPinAndEvict)
{
    TEnv env;
    Fill(env);

    for (ui64 pageNo = 0; pageNo < MaxCachedPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    ASSERT_EQ(MaxCachedPageCount, env.Storage->ReadCount);

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(0U, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(0U, stats.Evictions);

    for (ui64 pageNo = 0; pageNo < MaxCachedPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    ASSERT_EQ(MaxCachedPageCount, env.Storage->ReadCount);

    stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(0U, stats.Evictions);

    for (ui64 pageNo = MaxCachedPageCount;
            pageNo < DefaultPageCount; ++pageNo)
    {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheHits);
    ASSERT_EQ(2 * MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(MaxCachedPageCount, stats.Evictions);

    for (ui64 pageNo = 0; pageNo < PinnedPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(MaxCachedPageCount + PinnedPageCount, stats.CacheHits);
    ASSERT_EQ(2 * MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(MaxCachedPageCount, stats.Evictions);
}

TEST(PageStoreTest, ShouldTrackPinLoadsUponEviction)
{
    TEnv env;
    Fill(env);

    for (ui64 pageNo = PinnedPageCount;
            pageNo < MaxCachedPageCount + PinnedPageCount; ++pageNo)
    {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    for (ui64 pageNo = 0; pageNo < PinnedPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(0U, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount + PinnedPageCount, stats.CacheMisses);
    ASSERT_EQ(PinnedPageCount, stats.Evictions);
}

TEST(PageStoreTest, ShouldNotEvictDirtyPages)
{
    TEnv env;
    Fill(env);

    for (ui64 pageNo = 0; pageNo < DefaultPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(0U, stats.CacheHits);
    ASSERT_EQ(DefaultPageCount, stats.CacheMisses);
    ASSERT_EQ(DefaultPageCount - MaxCachedPageCount, stats.Evictions);

    //
    // Write 2 dirty pages.
    //

    const ui64 pageNo1 = PinnedPageCount;
    const ui64 pageNo2 = PinnedPageCount + 1;
    env.Write(1, pageNo1, '+');
    env.Write(2, pageNo2, '-');

    //
    // Trigger mass evictions.
    //

    for (ui64 pageNo = 0; pageNo < DefaultPageCount; ++pageNo) {
        if (pageNo == pageNo1 || pageNo == pageNo2) {
            continue;
        }

        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.CacheHits);
    ASSERT_EQ(2 * DefaultPageCount - PinnedPageCount, stats.CacheMisses);
    ASSERT_EQ(
        2 * DefaultPageCount - MaxCachedPageCount - PinnedPageCount,
        stats.Evictions);

    //
    // Dirty pages should stay in cache.
    //

    ASSERT_PAGE('+', env.Update(3, pageNo1));
    ASSERT_PAGE('-', env.Update(3, pageNo2));

    stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(PinnedPageCount + 2, stats.CacheHits);
    ASSERT_EQ(2 * DefaultPageCount - PinnedPageCount, stats.CacheMisses);
    ASSERT_EQ(
        2 * DefaultPageCount - MaxCachedPageCount - PinnedPageCount,
        stats.Evictions);
}

TEST(PageStoreTest, ShouldReportErrorIfFailedToAcquireCacheSlot)
{
    TEnv env;
    Fill(env);

    for (ui64 pageNo = 0; pageNo < PinnedPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    //
    // Dirtying all slots to run out of evictable slots.
    //

    for (ui64 pageNo = PinnedPageCount; pageNo < MaxCachedPageCount; ++pageNo) {
        env.Write(1, pageNo, '+');
    }

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(0U, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(0U, stats.Evictions);

    ASSERT_REJECTED(env.Lookup(MaxCachedPageCount));
}

TEST(PageStoreTest, ShouldDetectDirtyClear)
{
    TEnv env;
    Fill(env);

    for (ui64 pageNo = 0; pageNo < MaxCachedPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(0U, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(0U, stats.Evictions);

    env.Write(1, 10, '+');
    env.Write(1, 11, '+');
    env.Write(1, 12, '+');

    auto e = env.Store->Clear();
    ASSERT_EQ(E_INVALID_STATE, e.GetCode()) << FormatError(e);

    stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(3U, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(0U, stats.Evictions);

    env.Store->CommitPages(1, {10, 11, 12});

    e = env.Store->Clear();
    ASSERT_EQ(S_OK, e.GetCode()) << FormatError(e);

    stats = env.Store->CollectStats();
    ASSERT_EQ(0U, stats.CachedPageCount);
    ASSERT_EQ(0U, stats.PinnedPageCount);
    ASSERT_EQ(3U, stats.CacheHits);
    ASSERT_EQ(MaxCachedPageCount, stats.CacheMisses);
    ASSERT_EQ(0U, stats.Evictions);
}

TEST(PageStoreTest, ShouldProcessOutOfOrderEvictedSlotCommit)
{
    TEnv env;
    Fill(env);

    const ui64 pageNo = PinnedPageCount + 1;
    env.Write(1, pageNo, '-');
    env.Write(2, pageNo, '+');

    //
    // Ack later write commit, write @lsn=1 still not acked.
    //

    env.Store->CommitPages(2, {pageNo});
    env.Storage->Pages[pageNo] = '+';

    //
    // Trigger eviction.
    //

    for (ui64 pageNo = 0; pageNo < DefaultPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(2U, stats.CacheHits);
    ASSERT_EQ(DefaultPageCount, stats.CacheMisses);
    ASSERT_EQ(DefaultPageCount - MaxCachedPageCount, stats.Evictions);

    //
    // Add one more write - cache slot for pageNo is active again.
    //

    env.Write(3, pageNo, '=');

    //
    // Acking the old lsn.
    //

    env.Store->CommitPages(1, {pageNo});

    //
    // Consistency check.
    //

    ASSERT_PAGE('+', env.Lookup(pageNo));
    ASSERT_PAGE('=', env.Update(3, pageNo));
}

TEST(PageStoreTest, ShouldProcessOutOfOrderEvictedSlotReadForUpdate)
{
    TEnv env;
    Fill(env);

    const ui64 pageNo = PinnedPageCount + 1;
    env.Write(1, pageNo, '-');
    env.Write(2, pageNo, '+');

    //
    // Ack later write commit, write @lsn=1 still not acked.
    //

    env.Store->CommitPages(2, {pageNo});
    env.Storage->Pages[pageNo] = '+';

    //
    // Trigger eviction.
    //

    for (ui64 pageNo = 0; pageNo < DefaultPageCount; ++pageNo) {
        ASSERT_PAGE(env.Storage->Pages[pageNo], env.Lookup(pageNo));
    }

    auto stats = env.Store->CollectStats();
    ASSERT_EQ(MaxCachedPageCount, stats.CachedPageCount);
    ASSERT_EQ(PinnedPageCount, stats.PinnedPageCount);
    ASSERT_EQ(2U, stats.CacheHits);
    ASSERT_EQ(DefaultPageCount, stats.CacheMisses);
    ASSERT_EQ(DefaultPageCount - MaxCachedPageCount, stats.Evictions);

    //
    // Let's check that we can still read the '+' - even for a read-for-update.
    //

    ASSERT_PAGE('+', env.Update(3, pageNo));
}

TEST(PageStoreTest, ShouldLoadPagesWithOneRequest)
{
    TEnv env;
    Fill(env);

    const ui64 pageCount = 16;

    // A cached page is not read again.
    ASSERT_PAGE('d', env.Lookup(3));
    ASSERT_EQ(1U, env.Storage->ReadCount);

    ASSERT_OK(env.Store->LoadPages(0, pageCount));
    ASSERT_EQ(2U, env.Storage->ReadCount);

    for (ui64 pageNo = 0; pageNo < pageCount; ++pageNo) {
        ASSERT_PAGE(static_cast<char>('a' + pageNo), env.Lookup(pageNo));
    }
    ASSERT_EQ(2U, env.Storage->ReadCount);

    // Nothing to read.
    ASSERT_OK(env.Store->LoadPages(0, pageCount));
    ASSERT_EQ(2U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldLeavePagesNotLoadedUponLoadError)
{
    TEnv env;
    Fill(env);

    env.Storage->ReadError = MakeError(E_IO, "read failed");
    ASSERT_EQ(E_IO, env.Store->LoadPages(0, 4).GetCode());
    ASSERT_EQ(1U, env.Storage->ReadCount);

    ASSERT_PAGE('b', env.Lookup(1));
    ASSERT_EQ(2U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldReadPagesWithOneRequest)
{
    TEnv env;
    Fill(env);

    const auto read = [&](const TVector<TPageGroupRef>& refs)
    {
        TVector<TBuffer> pages;
        auto error = env.Store->ReadPagesForLookup(refs, &pages);
        EXPECT_FALSE(HasError(error)) << FormatError(error);

        TString result;
        for (const auto& page: pages) {
            result += page.Data()[0];
        }
        return result;
    };

    // A cached page is not read again.
    ASSERT_PAGE('d', env.Lookup(3));
    ASSERT_EQ(1U, env.Storage->ReadCount);

    const TVector<TPageGroupRef> refs = {
        {.FirstPageNo = 0, .PageCount = 2},
        {.FirstPageNo = 3, .PageCount = 3},
        {.FirstPageNo = 10, .PageCount = 2},
    };
    ASSERT_EQ("abdefkl", read(refs));
    ASSERT_EQ(2U, env.Storage->ReadCount);

    // Nothing to read.
    ASSERT_EQ("abdefkl", read(refs));
    ASSERT_EQ(2U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldReadPageGroupsWhichAreNotSorted)
{
    TEnv env;
    Fill(env);

    //
    // The page groups of a file range come in the order of the file offsets,
    // their pages are returned in the same order.
    //

    const TVector<TPageGroupRef> refs = {
        {.FirstPageNo = 10, .PageCount = 2},
        {.FirstPageNo = 3, .PageCount = 3},
        {.FirstPageNo = 12, .PageCount = 1},
        {.FirstPageNo = 0, .PageCount = 2},
    };

    TVector<TBuffer> pages;
    auto error = env.Store->ReadPagesForLookup(refs, &pages);
    ASSERT_OK(error);
    ASSERT_EQ(1U, env.Storage->ReadCount);

    TString result;
    for (const auto& page: pages) {
        result += page.Data()[0];
    }
    ASSERT_EQ("kldefmab", result);

    ASSERT_PAGE('k', env.Lookup(10));
    ASSERT_PAGE('a', env.Lookup(0));
    ASSERT_EQ(1U, env.Storage->ReadCount);
}

TEST(PageStoreTest, ShouldReleasePagesOfRejectedRead)
{
    TEnv env;
    Fill(env);

    const TVector<TPageGroupRef> refs = {{.FirstPageNo = 4, .PageCount = 3}};
    TVector<TBuffer> pages;

    //
    // Page 6 is being loaded by another reader: the read is rejected and
    // pages 4 and 5, which it has marked as loading, are released.
    //

    env.Storage->OnRead = [&] {
        auto error = env.Store->ReadPagesForLookup(refs, &pages);
        ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);
        ASSERT_TRUE(pages.empty());
    };
    ASSERT_PAGE('g', env.Lookup(6));

    auto error = env.Store->ReadPagesForLookup(refs, &pages);
    ASSERT_OK(error);
    ASSERT_EQ(3U, pages.size());
    ASSERT_EQ('e', pages[0].Data()[0]);
    ASSERT_EQ('g', pages[2].Data()[0]);
}
