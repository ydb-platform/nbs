#include "file_device.h"

#include "ut_helpers.h"

#include <cloud/fastshard/libs/journal/iface/device.h>

#include <cloud/storage/core/libs/aio/service.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/file_io_service.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/system/fstat.h>

namespace NCloud::NJournalled {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 DefaultPageSize = 4_KB;
constexpr ui64 DefaultPageCount = 64;

// a page filled with the given character
TString Page(char c, ui32 pageSize = DefaultPageSize)
{
    return TString(pageSize, c);
}

TString ZeroedPage(ui32 pageSize = DefaultPageSize)
{
    return TString(pageSize, '\0');
}

TVector<TPageRange> MakeRanges(
    const TVector<std::pair<ui64 /*firstPageNo*/, TVector<TString>>>& groups)
{
    TVector<TPageRange> ranges;

    for (const auto& [firstPageNo, content]: groups) {
        auto& range = ranges.emplace_back();
        range.FirstPageNo = firstPageNo;

        for (const auto& page: content) {
            range.Pages.emplace_back(page.data(), page.size());
        }
    }

    return ranges;
}

TVector<TPageRangeRef> MakeRangeRefs(
    const TVector<std::pair<ui64 /*firstPageNo*/, ui64 /*pageCount*/>>& refs)
{
    TVector<TPageRangeRef> rangeRefs;

    for (const auto& [firstPageNo, pageCount]: refs) {
        rangeRefs.push_back(
            {.FirstPageNo = firstPageNo, .PageCount = pageCount});
    }

    return rangeRefs;
}

// "a" for a page filled with 'a', "0" for a zeroed one, "?" for anything else
TString DescribePage(const TString& page)
{
    if (page.empty() || !AllOf(page, [&](char c) { return c == page[0]; })) {
        return "?";
    }

    return page[0] == '\0' ? "0" : TString(1, page[0]);
}

// "10:[a,b] 20:[c]"
TString DescribeGroups(const TVector<TPageGroup>& response)
{
    TVector<TString> groups;

    for (const auto& group: response) {
        TVector<TString> pages;
        for (const auto& page: group.Pages) {
            pages.push_back(DescribePage(page));
        }

        groups.push_back(
            TStringBuilder()
            << group.FirstPageNo << ":[" << JoinSeq(",", pages) << "]");
    }

    return JoinSeq(" ", groups);
}

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    TTempDir TempDir;
    IFileIOServicePtr FileIO;
    IDevicePtr Device;

    void SetUp(NUnitTest::TTestContext& /*context*/) override
    {
        FileIO = CreateAIOService();
        FileIO->Start();

        Device = CreateDevice();
    }

    void TearDown(NUnitTest::TTestContext& /*context*/) override
    {
        Device.reset();
        FileIO->Stop();
    }

    TString FilePath() const
    {
        return TempDir.Path() / "device";
    }

    IDevicePtr CreateDevice(
        ui64 pageCount = DefaultPageCount,
        ui32 pageSize = DefaultPageSize)
    {
        return CreateFileDevice(FileIO, FilePath(), pageCount, pageSize);
    }

    ui64 FileSize() const
    {
        return TFileStat(FilePath()).Size;
    }

    NProto::TError Write(
        const TVector<std::pair<ui64, TVector<TString>>>& groups)
    {
        return Device->WritePages(MakePageRangeViews(MakeRanges(groups)))
            .GetValueSync();
    }

    void WritePages(const TVector<std::pair<ui64, TVector<TString>>>& groups)
    {
        const auto error = Write(groups);

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            error.GetCode(),
            FormatError(error));
    }

    NProto::TError Zero(const TVector<std::pair<ui64, ui64>>& refs)
    {
        return Device->ZeroPages(MakeRangeRefs(refs)).GetValueSync();
    }

    void ZeroPages(const TVector<std::pair<ui64, ui64>>& refs)
    {
        const auto error = Zero(refs);

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            error.GetCode(),
            FormatError(error));
    }

    // the pages read are grouped after the refs they have been read for
    TResultOrError<TVector<TPageGroup>> Read(
        const TVector<std::pair<ui64, ui64>>& refs,
        ui32 pageSize = DefaultPageSize)
    {
        const auto rangeRefs = MakeRangeRefs(refs);

        const auto result =
            NJournalled::ReadPages(*Device, rangeRefs, pageSize);
        if (HasError(result)) {
            return result.GetError();
        }

        return GroupPages(rangeRefs, result.GetResult());
    }

    TVector<TPageGroup> ReadPagesResponse(
        const TVector<std::pair<ui64, ui64>>& refs)
    {
        auto response = Read(refs);

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response.GetError().GetCode(),
            FormatError(response.GetError()));

        return response.ExtractResult();
    }

    TString ReadPages(const TVector<std::pair<ui64, ui64>>& refs)
    {
        return DescribeGroups(ReadPagesResponse(refs));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFileDeviceTest)
{
    Y_UNIT_TEST_F(ShouldReadWrittenPages, TFixture)
    {
        WritePages({{10, {Page('a'), Page('b'), Page('c')}}});

        UNIT_ASSERT_VALUES_EQUAL("10:[a,b,c]", ReadPages({{10, 3}}));

        // any subrange is readable as well

        UNIT_ASSERT_VALUES_EQUAL("11:[b]", ReadPages({{11, 1}}));
    }

    Y_UNIT_TEST_F(ShouldWriteEveryPageGroupOfRequest, TFixture)
    {
        WritePages({{10, {Page('a'), Page('b')}}, {20, {Page('c')}}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[a,b] 20:[c]",
            ReadPages({{10, 2}, {20, 1}}));
    }

    Y_UNIT_TEST_F(ShouldOverwritePages, TFixture)
    {
        WritePages({{10, {Page('a'), Page('b'), Page('c')}}});

        // the new content overrides the previous one, page by page

        WritePages({{11, {Page('B')}}});

        UNIT_ASSERT_VALUES_EQUAL("10:[a,B,c]", ReadPages({{10, 3}}));

        // an overlapping write overrides the pages it covers only

        WritePages({{9, {Page('Z'), Page('A'), Page('B')}}});

        UNIT_ASSERT_VALUES_EQUAL(
            "9:[Z,A,B,c]",
            ReadPages({{9, 4}}));
    }

    Y_UNIT_TEST_F(ShouldReadZeroedPagesNeverWritten, TFixture)
    {
        {
            const auto response = ReadPagesResponse({{10, 3}});

            UNIT_ASSERT_VALUES_EQUAL(1, response.size());

            const auto& group = response[0];
            UNIT_ASSERT_VALUES_EQUAL(10, group.FirstPageNo);
            UNIT_ASSERT_VALUES_EQUAL(3, group.Pages.size());

            for (const auto& content: group.Pages) {
                UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), content);
            }
        }

        // the pages around the written ones are zeroed as well

        WritePages({{11, {Page('b')}}});

        {
            const auto response = ReadPagesResponse({{10, 3}});

            UNIT_ASSERT_VALUES_EQUAL(1, response.size());

            const auto& group = response[0];
            UNIT_ASSERT_VALUES_EQUAL(3, group.Pages.size());
            UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), group.Pages[0]);
            UNIT_ASSERT_VALUES_EQUAL(Page('b'), group.Pages[1]);
            UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), group.Pages[2]);
        }
    }

    Y_UNIT_TEST_F(ShouldReturnPageGroupPerPageGroupRef, TFixture)
    {
        WritePages({{10, {Page('a')}}});

        // a ref without pages yields an empty page group

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[a] 20:[]",
            ReadPages({{10, 1}, {20, 0}}));

        UNIT_ASSERT_VALUES_EQUAL("", ReadPages({}));
    }

    Y_UNIT_TEST_F(ShouldAcceptEmptyWriteRequest, TFixture)
    {
        WritePages({});
        WritePages({{10, {}}});
    }

    Y_UNIT_TEST_F(ShouldReadAndWriteWholeDevice, TFixture)
    {
        TVector<TString> pages;
        for (ui64 i = 0; i != DefaultPageCount; ++i) {
            pages.push_back(Page('a' + i % 26));
        }

        WritePages({{0, pages}});

        const auto response = ReadPagesResponse({{0, DefaultPageCount}});

        UNIT_ASSERT_VALUES_EQUAL(1, response.size());

        const auto& group = response[0];
        UNIT_ASSERT_VALUES_EQUAL(DefaultPageCount, group.Pages.size());

        for (ui64 i = 0; i != DefaultPageCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(pages[i], group.Pages[i], i);
        }
    }

    Y_UNIT_TEST_F(ShouldKeepPagesInFile, TFixture)
    {
        WritePages({{10, {Page('a'), Page('b')}}});

        // the pages are where they are supposed to be

        TString content = TFileInput(FilePath()).ReadAll();

        UNIT_ASSERT_VALUES_EQUAL(
            DefaultPageCount * DefaultPageSize,
            content.size());
        UNIT_ASSERT_VALUES_EQUAL(
            ZeroedPage(10 * DefaultPageSize),
            content.substr(0, 10 * DefaultPageSize));
        UNIT_ASSERT_VALUES_EQUAL(
            Page('a') + Page('b'),
            content.substr(10 * DefaultPageSize, 2 * DefaultPageSize));

        // and are still there when the device is reopened

        Device.reset();
        Device = CreateDevice();

        UNIT_ASSERT_VALUES_EQUAL("10:[a,b]", ReadPages({{10, 2}}));
    }

    Y_UNIT_TEST_F(ShouldCreateFileOfDeviceSize, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultPageCount * DefaultPageSize,
            FileSize());
    }

    Y_UNIT_TEST_F(ShouldGrowShorterFile, TFixture)
    {
        Device.reset();

        TFileOutput(FilePath()).Write(Page('a') + Page('b'));

        Device = CreateDevice();

        UNIT_ASSERT_VALUES_EQUAL(
            DefaultPageCount * DefaultPageSize,
            FileSize());

        // the existing content is kept, the rest is zeroed

        UNIT_ASSERT_VALUES_EQUAL("0:[a,b]", ReadPages({{0, 2}}));

        const auto response = ReadPagesResponse({{2, 1}});
        UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), response[0].Pages[0]);
    }

    Y_UNIT_TEST_F(ShouldNotTruncateLongerFile, TFixture)
    {
        Device.reset();

        const ui64 pageCount = DefaultPageCount + 1;

        Device = CreateDevice(pageCount);
        WritePages({{pageCount - 1, {Page('x')}}});

        Device.reset();
        Device = CreateDevice(DefaultPageCount);

        UNIT_ASSERT_VALUES_EQUAL(pageCount * DefaultPageSize, FileSize());

        // the page beyond the device is not reachable through it though

        const auto response = Read({{pageCount - 1, 1}});
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response.GetError().GetCode(),
            FormatError(response.GetError()));
    }

    Y_UNIT_TEST_F(ShouldRejectPageOfWrongSizeOnWrite, TFixture)
    {
        for (ui32 size: {DefaultPageSize - 1, DefaultPageSize + 1, 0u}) {
            const auto error = Write({{10, {Page('a'), Page('b', size)}}});

            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                error.GetCode(),
                FormatError(error));
        }

        // nothing has been written

        const auto response = ReadPagesResponse({{10, 1}});
        UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), response[0].Pages[0]);
    }

    Y_UNIT_TEST_F(ShouldRejectPageBufferOfWrongSizeOnRead, TFixture)
    {
        for (ui32 size: {DefaultPageSize - 1, DefaultPageSize + 1, 0u}) {
            const auto response = Read({{10, 1}}, size);

            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }
    }

    Y_UNIT_TEST_F(ShouldRejectPagesBeyondDevice, TFixture)
    {
        // the last page is writable and readable

        WritePages({{DefaultPageCount - 1, {Page('z')}}});

        UNIT_ASSERT_VALUES_EQUAL(
            "63:[z]",
            ReadPages({{DefaultPageCount - 1, 1}}));

        // an empty group right after it is fine as well

        WritePages({{DefaultPageCount, {}}});

        UNIT_ASSERT_VALUES_EQUAL("64:[]", ReadPages({{DefaultPageCount, 0}}));

        // anything beyond it is not

        const TVector<std::pair<ui64, ui64>> ranges {
            {DefaultPageCount - 1, 2},
            {DefaultPageCount, 1},
            {DefaultPageCount + 1, 0},
            {Max<ui64>(), 1},
            {Max<ui64>(), 0},
            {1, Max<ui64>()},
        };

        for (const auto& [firstPageNo, pageCount]: ranges) {
            const auto description = TStringBuilder()
                << "[" << firstPageNo << ", " << pageCount << "]";

            TVector<TString> pages;
            for (ui64 i = 0; i != Min<ui64>(pageCount, 2); ++i) {
                pages.push_back(Page('a'));
            }

            // the caller brings the pages of a write and the page buffers of
            // a read, so a range that is too large to make them is skipped
            if (pages.size() != pageCount) {
                continue;
            }

            const auto error = Write({{firstPageNo, pages}});

            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                error.GetCode(),
                description << ": " << FormatError(error));

            const auto response = Read({{firstPageNo, pageCount}});

            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response.GetError().GetCode(),
                description << ": " << FormatError(response.GetError()));
        }
    }

    Y_UNIT_TEST_F(ShouldRejectWholeRequestIfAnyGroupIsInvalid, TFixture)
    {
        const auto error = Write({
            {10, {Page('a')}},
            {DefaultPageCount, {Page('b')}},
        });

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            error.GetCode(),
            FormatError(error));

        // the valid group has not been written either

        const auto response = ReadPagesResponse({{10, 1}});
        UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), response[0].Pages[0]);
    }

    Y_UNIT_TEST_F(ShouldZeroPages, TFixture)
    {
        WritePages({
            {10, {Page('a'), Page('b'), Page('c'), Page('d')}},
            {20, {Page('e'), Page('f')}},
        });

        // every range of the request is zeroed, the other pages are kept

        ZeroPages({{11, 2}, {21, 1}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[a,0,0,d] 20:[e,0]",
            ReadPages({{10, 4}, {20, 2}}));

        // empty ranges are fine

        ZeroPages({{10, 0}, {DefaultPageCount, 0}});
        ZeroPages({});

        UNIT_ASSERT_VALUES_EQUAL("10:[a]", ReadPages({{10, 1}}));
    }

    Y_UNIT_TEST_F(ShouldZeroLargeRange, TFixture)
    {
        constexpr ui64 pageCount = 1_MB / DefaultPageSize + 3;

        Device = CreateDevice(pageCount + 2);

        TVector<TString> pages(pageCount + 2, Page('a'));
        WritePages({{0, pages}});

        ZeroPages({{1, pageCount}});

        const auto response = ReadPagesResponse({{0, pageCount + 2}});
        const auto& content = response[0].Pages;

        UNIT_ASSERT_VALUES_EQUAL(pageCount + 2, content.size());
        UNIT_ASSERT_VALUES_EQUAL("a", DescribePage(content[0]));
        for (ui64 i = 1; i <= pageCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C("0", DescribePage(content[i]), i);
        }
        UNIT_ASSERT_VALUES_EQUAL("a", DescribePage(content[pageCount + 1]));
    }

    Y_UNIT_TEST_F(ShouldFreeZeroedPages, TFixture)
    {
        constexpr ui64 pageCount = 1_MB / DefaultPageSize;

        Device = CreateDevice(pageCount);

        //
        // Check the new file before the first write: it has no data yet, so
        // a file system that counts allocated blocks reports less than the
        // file size. Some file systems (for example, filestore) derive the
        // block count from the file size and always report the full size
        //

        const bool countsAllocatedBlocks =
            TFileStat(FilePath()).AllocationSize < pageCount * DefaultPageSize;

        TVector<TString> pages(pageCount, Page('a'));
        WritePages({{0, pages}});

        const ui64 allocatedBefore = TFileStat(FilePath()).AllocationSize;
        UNIT_ASSERT_GE(allocatedBefore, pageCount * DefaultPageSize);

        ZeroPages({{0, pageCount}});

        //
        // Check that the pages are punched out of the file, not overwritten.
        // Skip the check when the file system cannot show it
        //

        if (countsAllocatedBlocks) {
            const ui64 allocatedAfter = TFileStat(FilePath()).AllocationSize;
            UNIT_ASSERT_LT(allocatedAfter, allocatedBefore);
        }

        UNIT_ASSERT_VALUES_EQUAL(pageCount * DefaultPageSize, FileSize());
    }

    Y_UNIT_TEST_F(ShouldRejectZeroingPagesBeyondDevice, TFixture)
    {
        WritePages({{10, {Page('a')}}});

        const TVector<std::pair<ui64, ui64>> ranges {
            {DefaultPageCount - 1, 2},
            {DefaultPageCount, 1},
            {DefaultPageCount + 1, 0},
            {Max<ui64>(), 1},
            {1, Max<ui64>()},
        };

        for (const auto& [firstPageNo, pageCount]: ranges) {
            // the valid range of the request is not zeroed either

            const auto error = Zero({{10, 1}, {firstPageNo, pageCount}});

            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                error.GetCode(),
                "[" << firstPageNo << ", " << pageCount << "]: "
                    << FormatError(error));

            UNIT_ASSERT_VALUES_EQUAL("10:[a]", ReadPages({{10, 1}}));
        }
    }

    Y_UNIT_TEST_F(ShouldThrowIfFileCanNotBeOpened, TFixture)
    {
        UNIT_ASSERT_EXCEPTION(
            CreateFileDevice(
                FileIO,
                TempDir.Path() / "missing" / "device",
                DefaultPageCount,
                DefaultPageSize),
            yexception);
    }

    Y_UNIT_TEST_F(ShouldThrowOnPageSizeUnfitForDirectIO, TFixture)
    {
        for (ui32 size: {0u, 512u, DefaultPageSize - 1, DefaultPageSize + 512})
        {
            UNIT_ASSERT_EXCEPTION_C(
                CreateDevice(DefaultPageCount, size),
                yexception,
                size);
        }

        // any multiple of 4 KiB is fine

        CreateDevice(DefaultPageCount, 2 * DefaultPageSize);
    }
}

}   // namespace NCloud::NJournalled
