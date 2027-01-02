#include <cloud/fastshard/libs/filesystem/impl/model/format_page.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/bitmap.h>
#include <util/generic/hash_set.h>
#include <util/random/fast.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t PageSize = 4_KB;
constexpr ui64 PinnedPageCount = 0;
constexpr ui64 MaxCachedPageCount = 1024;

////////////////////////////////////////////////////////////////////////////////

TVector<ui64> CollectPages(const TPageGroupMap& groups)
{
    TVector<ui64> res;
    for (const auto& [firstPageNo, content]: groups) {
        for (ui64 i = 0; i < content.size(); ++i) {
            res.push_back(firstPageNo + i);
        }
    }

    return res;
}

void Flush(TWriteContext& writeContext, IPageStore& pageStore)
{
    pageStore.CommitPages(
        writeContext.Lsn,
        CollectPages(writeContext.PageGroups));
}

void Rollback(TWriteContext& writeContext, IPageStore& pageStore)
{
    pageStore.RollbackPages(
        writeContext.Lsn,
        CollectPages(writeContext.PageGroups));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(FormatPageTest, ChecksVersions)
{
    auto pageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PinnedPageCount,
        .MaxCachedPageCount = MaxCachedPageCount,
    });

    const ui64 pageNo = 11;
    TFormatPage formatPage;
    formatPage.Init(pageNo, pageStore);

    ui32 minVersion = 1;
    ui32 version = 1;
    TString description = "something";

    {
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage.RegisterStart(
            EComponentId::SuperBlock,
            minVersion,
            version,
            description,
            writeContext);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        Flush(writeContext, *pageStore);
    }

    EXPECT_EQ("G=1 P=11 MV=1 V=1 D={something}", formatPage.Describe());

    ++version;
    description = "something2";

    TFormatPage formatPage2;
    formatPage2.Init(pageNo, pageStore);

    {
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage2.RegisterStart(
            EComponentId::SuperBlock,
            minVersion,
            version,
            description,
            writeContext);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        Flush(writeContext, *pageStore);
    }

    EXPECT_EQ("G=2 P=11 MV=1 V=2 D={something2}", formatPage2.Describe());

    ++version;
    minVersion = version;

    TFormatPage formatPage3;
    formatPage3.Init(pageNo, pageStore);

    {
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage3.RegisterStart(
            EComponentId::SuperBlock,
            minVersion,
            version,
            description,
            writeContext);
        EXPECT_EQ(E_INVALID_STATE, e.GetCode()) << FormatError(e);

        Rollback(writeContext, *pageStore);
    }

    EXPECT_EQ("G=0 P=11 MV=0 V=0 D={}", formatPage3.Describe());
}

TEST(FormatPageTest, ErrorsOnGarbage)
{
    auto pageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PinnedPageCount,
        .MaxCachedPageCount = MaxCachedPageCount,
    });

    const ui64 pageNo = 11;
    TFormatPage formatPage;
    formatPage.Init(pageNo, pageStore);

    ui32 minVersion = 1;
    ui32 version = 1;
    TString description = "something";

    {
        TBuffer page;
        page.Resize(PageSize);
        memset(page.Data(), 1, PageSize);
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = pageStore->WritePage(
            writeContext.Lsn,
            pageNo,
            page,
            writeContext.PageGroups);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        Flush(writeContext, *pageStore);
    }

    {
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage.RegisterStart(
            EComponentId::SuperBlock,
            minVersion,
            version,
            description,
            writeContext);
        EXPECT_EQ(E_INVALID_STATE, e.GetCode()) << FormatError(e);

        Rollback(writeContext, *pageStore);
    }

    EXPECT_EQ("G=0 P=11 MV=0 V=0 D={}", formatPage.Describe());
}

TEST(FormatPageTest, ErrorsOnWrongPageNo)
{
    auto pageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PinnedPageCount,
        .MaxCachedPageCount = MaxCachedPageCount,
    });

    const ui64 pageNo = 11;
    TFormatPage formatPage;
    formatPage.Init(pageNo, pageStore);

    ui32 minVersion = 1;
    ui32 version = 1;
    TString description = "something";

    {
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage.RegisterStart(
            EComponentId::SuperBlock,
            minVersion,
            version,
            description,
            writeContext);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        Flush(writeContext, *pageStore);
    }

    EXPECT_EQ("G=1 P=11 MV=1 V=1 D={something}", formatPage.Describe());

    const ui64 pageNo2 = 21;

    {
        TBuffer originalPage;
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = pageStore->ReadPageForLookup(pageNo, &originalPage);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        TBuffer page;
        page.Resize(PageSize);
        memcpy(page.Data(), originalPage.Data(), PageSize);
        TPageGroupMap pageGroups;
        e = pageStore->WritePage(
            pageStore->AllocateLsn(),
            pageNo2,
            page,
            pageGroups);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        Flush(writeContext, *pageStore);
    }

    TFormatPage formatPage2;
    formatPage2.Init(pageNo2, pageStore);

    {
        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage2.RegisterStart(
            EComponentId::SuperBlock,
            minVersion,
            version,
            description,
            writeContext);
        EXPECT_EQ(E_INVALID_STATE, e.GetCode()) << FormatError(e);

        Rollback(writeContext, *pageStore);
    }

    EXPECT_EQ("G=0 P=21 MV=0 V=0 D={}", formatPage2.Describe());
}

TEST(FormatPageTest, ErrorsOnWrongComponentId)
{
    auto pageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PinnedPageCount,
        .MaxCachedPageCount = MaxCachedPageCount,
    });

    const ui64 pageNo = 11;
    const ui32 version = 1;

    const auto registerStart = [&](EComponentId componentId)
    {
        TFormatPage formatPage;
        formatPage.Init(pageNo, pageStore);

        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage.RegisterStart(
            componentId,
            version /* minVersion */,
            version,
            "something",
            writeContext);
        if (HasError(e)) {
            Rollback(writeContext, *pageStore);
        } else {
            Flush(writeContext, *pageStore);
        }

        return e;
    };

    auto e = registerStart(EComponentId::NodeTable);
    EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

    //
    // The page belongs to another component.
    //

    e = registerStart(EComponentId::NameTable);
    EXPECT_EQ(E_INVALID_STATE, e.GetCode()) << FormatError(e);

    e = registerStart(EComponentId::NodeTable);
    EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
}

TEST(FormatPageTest, StoresLayout)
{
    auto pageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PinnedPageCount,
        .MaxCachedPageCount = MaxCachedPageCount,
    });

    const ui64 pageNo = 11;
    const ui32 version = 1;

    const auto registerStart = [&](ui64 pageCount, TStringBuf layout)
    {
        TFormatPage formatPage;
        formatPage.Init(pageNo, pageStore);
        formatPage.SetLayout(pageCount, layout);

        TWriteContext writeContext;
        writeContext.Lsn = pageStore->AllocateLsn();
        auto e = formatPage.RegisterStart(
            EComponentId::NodeTable,
            version /* minVersion */,
            version,
            "something",
            writeContext);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        Flush(writeContext, *pageStore);

        return TString(formatPage.GetStoredComponentLayout());
    };

    const auto padded = [](TStringBuf layout)
    {
        TString s(layout);
        s.resize(ComponentLayoutCapacity, 0);
        return s;
    };

    //
    // A new page has no stored layout, the next start finds the layout of
    // the previous one.
    //

    EXPECT_EQ(padded({}), registerStart(5 /* pageCount */, "layout1"));
    EXPECT_EQ(padded("layout1"), registerStart(7 /* pageCount */, "layout2"));

    TBuffer page;
    auto e = pageStore->ReadPageForLookup(pageNo, &page);
    ASSERT_EQ(S_OK, e.GetCode()) << FormatError(e);

    TFormatPageSlot slot;
    memcpy(&slot, page.Data(), sizeof(slot));
    EXPECT_EQ(EComponentId::NodeTable, slot.ComponentId);
    EXPECT_EQ(pageNo, slot.PageNo);
    EXPECT_EQ(7U, slot.PageCount);
    EXPECT_EQ(pageNo + 7, slot.NextComponentPageNo);
    EXPECT_EQ(
        padded("layout2"),
        TString(slot.ComponentLayout, ComponentLayoutCapacity));
}
