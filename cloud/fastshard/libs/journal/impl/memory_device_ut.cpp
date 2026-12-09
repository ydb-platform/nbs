#include "memory_device.h"

#include "ut_helpers.h"

#include <cloud/fastshard/libs/journal/iface/device.h>

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>
#include <util/string/join.h>

namespace NCloud::NJournalled {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 DefaultPageSize = 4096;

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

TString ZeroedPage(ui32 pageSize = DefaultPageSize)
{
    return TString(pageSize, '\0');
}

// "10:[a,b] 20:[c]", the pages are shown without the zeroes at their ends
TString DescribeGroups(const TVector<TPageGroup>& response)
{
    TVector<TString> groups;

    for (const auto& group: response) {
        TVector<TString> pages;
        for (const auto& page: group.Pages) {
            pages.push_back(TrimPage(page));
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
    IDevicePtr Device;

    void SetUp(NUnitTest::TTestContext& /*context*/) override
    {
        Device = CreateInMemoryDevice(DefaultPageSize);
    }

    void WritePages(
        const TVector<std::pair<ui64, TVector<TString>>>& groups)
    {
        const auto error =
            Device->WritePages(MakePageRangeViews(MakeRanges(groups)))
                .GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
    }

    void ZeroPages(const TVector<std::pair<ui64, ui64>>& refs)
    {
        const auto error =
            Device->ZeroPages(MakeRangeRefs(refs)).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
    }

    // the pages read are grouped after the refs they have been read for
    TVector<TPageGroup> ReadPagesResponse(
        const TVector<std::pair<ui64, ui64>>& refs,
        ui32 pageSize = DefaultPageSize)
    {
        const auto rangeRefs = MakeRangeRefs(refs);

        const auto result =
            NJournalled::ReadPages(*Device, rangeRefs, pageSize);

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            result.GetError().GetCode(),
            FormatError(result.GetError()));

        auto groups = GroupPages(rangeRefs, result.GetResult());

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            groups.GetError().GetCode(),
            FormatError(groups.GetError()));

        return groups.ExtractResult();
    }

    TString ReadPages(const TVector<std::pair<ui64, ui64>>& refs)
    {
        return DescribeGroups(ReadPagesResponse(refs));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TInMemoryDeviceTest)
{
    Y_UNIT_TEST_F(ShouldZeroPages, TFixture)
    {
        WritePages({{10, {"a", "b", "c", "d"}}, {20, {"e", "f"}}});

        // every range of the request is zeroed, the other pages are kept

        ZeroPages({{11, 2}, {21, 1}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[a,,,d] 20:[e,]",
            ReadPages({{10, 4}, {20, 2}}));

        // zeroing the pages never written and empty ranges is fine

        ZeroPages({{100, 3}, {10, 0}});

        UNIT_ASSERT_VALUES_EQUAL("10:[a]", ReadPages({{10, 1}}));

        // a zeroed page can be written again

        WritePages({{11, {"B"}}});

        UNIT_ASSERT_VALUES_EQUAL("11:[B]", ReadPages({{11, 1}}));
    }

    Y_UNIT_TEST_F(ShouldReadWrittenPages, TFixture)
    {
        WritePages({{10, {"a", "b", "c"}}});

        UNIT_ASSERT_VALUES_EQUAL("10:[a,b,c]", ReadPages({{10, 3}}));

        // any subrange is readable as well

        UNIT_ASSERT_VALUES_EQUAL("11:[b]", ReadPages({{11, 1}}));
    }

    Y_UNIT_TEST_F(ShouldWriteEveryPageRangeOfRequest, TFixture)
    {
        WritePages({{10, {"a", "b"}}, {20, {"c"}}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[a,b] 20:[c]",
            ReadPages({{10, 2}, {20, 1}}));
    }

    Y_UNIT_TEST_F(ShouldOverwritePages, TFixture)
    {
        WritePages({{10, {"a", "b", "c"}}});

        // the new content overrides the previous one, page by page

        WritePages({{11, {"B"}}});

        UNIT_ASSERT_VALUES_EQUAL("10:[a,B,c]", ReadPages({{10, 3}}));

        // an overlapping write overrides the pages it covers only

        WritePages({{9, {"Z", "A", "B"}}});

        UNIT_ASSERT_VALUES_EQUAL("9:[Z,A,B,c]", ReadPages({{9, 4}}));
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
                UNIT_ASSERT_VALUES_EQUAL(DefaultPageSize, content.size());
                UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), content);
            }
        }

        // the pages around the written ones are zeroed as well

        WritePages({{11, {"b"}}});

        {
            const auto response = ReadPagesResponse({{10, 3}});

            UNIT_ASSERT_VALUES_EQUAL(1, response.size());

            const auto& group = response[0];
            UNIT_ASSERT_VALUES_EQUAL(3, group.Pages.size());
            UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), group.Pages[0]);
            UNIT_ASSERT_VALUES_EQUAL("b", TrimPage(group.Pages[1]));
            UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(), group.Pages[2]);
        }
    }

    Y_UNIT_TEST_F(ShouldZeroPagesAccordingToDevicePageSize, TFixture)
    {
        Device = CreateInMemoryDevice(512);

        const auto response = ReadPagesResponse({{10, 1}}, 512);

        UNIT_ASSERT_VALUES_EQUAL(1, response.size());

        const auto& group = response[0];
        UNIT_ASSERT_VALUES_EQUAL(1, group.Pages.size());
        UNIT_ASSERT_VALUES_EQUAL(512, group.Pages[0].size());
        UNIT_ASSERT_VALUES_EQUAL(ZeroedPage(512), group.Pages[0]);
    }

    Y_UNIT_TEST_F(ShouldRejectPageBufferOfWrongSizeOnRead, TFixture)
    {
        for (ui32 size: {DefaultPageSize - 1, DefaultPageSize + 1, 0u}) {
            const auto result =
                NJournalled::ReadPages(*Device, {{10, 1}}, size);

            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                result.GetError().GetCode(),
                FormatError(result.GetError()));
        }
    }

    Y_UNIT_TEST_F(ShouldReturnPagePerRequestedPage, TFixture)
    {
        WritePages({{10, {"a"}}});

        // a ref without pages yields no pages

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[a] 20:[]",
            ReadPages({{10, 1}, {20, 0}}));

        UNIT_ASSERT_VALUES_EQUAL("", ReadPages({}));
    }
}

}   // namespace NCloud::NJournalled
