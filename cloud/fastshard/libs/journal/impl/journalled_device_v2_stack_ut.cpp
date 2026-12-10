#include "journalled_device_v2.h"

#include "device_page_store.h"
#include "journal.h"
#include "key_buffer_store.h"
#include "log_record.h"
#include "memory_device.h"
#include "ut_helpers.h"

#include <cloud/fastshard/libs/journal/iface/device.h>
#include <cloud/fastshard/libs/journal/iface/journalled_device.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/system/mutex.h>

#include <functional>
#include <utility>

namespace NCloud::NJournalled {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The page size of the journal and of the data device - a page holds exactly
// one tagged content string, see MakeContent.
constexpr ui32 DataPageSize = 4;
constexpr ui64 DefaultJournalPageCount = 32;

// The size of the data device - the journal rejects the pages outside of it.
constexpr ui64 DataDevicePageCount = 1024;

// The metadata store keeps one entry per in-flight record plus the journal
// metadata, and its pages carry a 48 byte header.
constexpr ui32 MetaPageSize = 256;
constexpr ui64 DefaultMetaPageCount = 64;

constexpr TStringBuf DeviceUUID = "test-device";

constexpr auto WaitTimeout = TDuration::Seconds(30);
constexpr auto PollInterval = TDuration::MilliSeconds(10);

// "<firstPageNo>x<pageCount>" pairs
using TGroups = TVector<std::pair<ui64 /*firstPageNo*/, ui64 /*pageCount*/>>;

////////////////////////////////////////////////////////////////////////////////

// Exactly DataPageSize bytes - the tag says which record wrote the page,
// e.g. "A010".
TString MakeContent(char tag, ui64 pageNo)
{
    return Sprintf("%c%03u", tag, static_cast<ui32>(pageNo % 1000));
}

TVector<TPageRange> MakeRanges(char tag, const TGroups& groups)
{
    TVector<TPageRange> ranges;

    for (const auto& [firstPageNo, pageCount]: groups) {
        auto& range = ranges.emplace_back();
        range.FirstPageNo = firstPageNo;

        for (ui64 i = 0; i < pageCount; ++i) {
            const auto content = MakeContent(tag, firstPageNo + i);
            range.Pages.emplace_back(content.data(), content.size());
        }
    }

    return ranges;
}

TVector<TPageRangeRef> MakeRangeRefs(const TGroups& refs)
{
    TVector<TPageRangeRef> rangeRefs;

    for (const auto& [firstPageNo, pageCount]: refs) {
        rangeRefs.push_back(
            {.FirstPageNo = firstPageNo, .PageCount = pageCount});
    }

    return rangeRefs;
}

// A page that has never been written reads back as a zeroed one.
TString DescribeContent(TStringBuf content)
{
    if (AllOf(content, [](char byte) { return byte == 0; })) {
        return "----";
    }

    return TString{content};
}

// "10:[A010,A011] 20:[A020]"
TString DescribeRanges(const TVector<TPageRange>& ranges)
{
    TVector<TString> groups;

    for (const auto& range: ranges) {
        TVector<TString> contents;
        for (const auto& page: range.Pages) {
            contents.push_back(
                DescribeContent(TStringBuf{page.Data(), page.Size()}));
        }

        groups.push_back(
            TStringBuilder()
            << range.FirstPageNo << ":[" << JoinSeq(",", contents) << "]");
    }

    return JoinSeq(" ", groups);
}

// "10:[A010,A011] 20:[A020]" - the pages are grouped by the refs they were
// read for
TString DescribePages(
    const TVector<TPageRangeRef>& rangeRefs,
    const TVector<TBuffer>& pages)
{
    TVector<TPageRange> ranges;

    size_t pageIndex = 0;
    for (const auto& ref: rangeRefs) {
        auto& range = ranges.emplace_back();
        range.FirstPageNo = ref.FirstPageNo;

        for (ui64 i = 0; i != ref.PageCount; ++i) {
            UNIT_ASSERT(pageIndex < pages.size());

            const auto& page = pages[pageIndex++];
            range.Pages.emplace_back(page.Data(), page.Size());
        }
    }

    UNIT_ASSERT_VALUES_EQUAL(pages.size(), pageIndex);

    return DescribeRanges(ranges);
}

// "1<-0 10:[A010]; 2<-1 20:[B020]"
TString DescribeRecords(const TResultOrError<TJournalTail>& tail)
{
    UNIT_ASSERT_C(!HasError(tail), FormatError(tail.GetError()));

    TVector<TString> records;

    for (const auto& record: tail.GetResult().Records) {
        TStringBuilder sb;
        sb << record.Lsn << "<-" << record.PrevLsn;

        if (const auto ranges = DescribeRanges(record.Ranges)) {
            sb << " " << ranges;
        }

        records.push_back(sb);
    }

    return JoinSeq("; ", records);
}

////////////////////////////////////////////////////////////////////////////////

// An in-memory device that keeps the page ranges it was given to write, so a
// test can look at the shape of the ones the flush cycle makes up on its own.
struct TRecordingDevice final: public IDevice
{
    const IDevicePtr Impl = CreateInMemoryDevice(DataPageSize);

    mutable TMutex Mutex;
    TVector<TVector<TPageRange>> Writes;

    TFuture<NProto::TError> ReadPages(
        TVector<TPageRangeView> rangeViews) override
    {
        return Impl->ReadPages(std::move(rangeViews));
    }

    TFuture<NProto::TError> WritePages(
        TVector<TConstPageRangeView> ranges) override
    {
        with_lock (Mutex) {
            Writes.push_back(CopyPageRanges(ranges));
        }

        return Impl->WritePages(std::move(ranges));
    }

    TFuture<NProto::TError> ZeroPages(TVector<TPageRangeRef> ranges) override
    {
        return Impl->ZeroPages(std::move(ranges));
    }

    TVector<TVector<TPageRange>> GetWrites() const
    {
        with_lock (Mutex) {
            return Writes;
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

// The whole stack over three in-memory devices: the journal metadata store
// lives on one, the journal data on another, and the third one is the data
// device the records are eventually flushed to.
struct TFixture: public NUnitTest::TBaseFixture
{
    ILoggingServicePtr Logging;
    TExecutorPtr Executor;

    IDevicePtr LogMetaDevice;
    IDevicePtr LogDataDevice;
    std::shared_ptr<TRecordingDevice> DataDevice;

    // the number of journal pages and metadata pages the next stack is given
    ui64 JournalPageCount = DefaultJournalPageCount;
    ui64 MetaPageCount = DefaultMetaPageCount;

    IKeyBufferStorePtr MetaStore;
    IDevicePageStorePtr PageStore;
    IJournalPtr Journal;
    IJournalledDevicePtr Device;

    bool Started = false;

    void SetUp(NUnitTest::TTestContext& /*context*/) override
    {
        Logging = CreateLoggingService(
            "console",
            {.FiltrationLevel = TLOG_RESOURCES});
        Logging->Start();

        Executor = TExecutor::Create("TestExecutor");
        Executor->Start();

        LogMetaDevice = CreateInMemoryDevice(MetaPageSize);
        LogDataDevice = CreateInMemoryDevice(DataPageSize);
        DataDevice = std::make_shared<TRecordingDevice>();

        Restart();
    }

    void TearDown(NUnitTest::TTestContext& /*context*/) override
    {
        Stop();

        Executor->Stop();
        Logging->Stop();
    }

    // Builds the stack anew over the very same devices and starts it - what a
    // restart does. Everything above the devices is rebuilt from scratch and
    // restored from what they hold.
    void Restart()
    {
        Stop();

        MetaStore = CreateDeviceKeyBufferStore(
            Logging,
            LogMetaDevice,
            MetaPageCount,
            MetaPageSize,
            CalculateMinRecordBufferSize());

        // the journal is the only caller and hands the store back the pages
        // it has allocated itself, and the ranges of a client request are
        // validated by the device before the journal ever looks them up
        PageStore = CreateDevicePageStore(
            LogDataDevice,
            JournalPageCount,
            DataPageSize,
            EDevicePageStoreMode::Trusted);
        Journal = CreateJournal(
            Logging,
            Executor,
            MetaStore,
            PageStore,
            TString{DeviceUUID},
            DataDevicePageCount,
            DataPageSize);
        Device = CreateJournalledDeviceV2(
            Logging,
            Executor,
            Journal,
            DataDevice,
            TString{DeviceUUID});

        const auto error = Device->Start().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));

        Started = true;
    }

    void Stop()
    {
        if (!Started) {
            return;
        }

        Device->Stop().Wait();

        Started = false;
    }

    ui32 WriteRecord(ui64 lsn, ui64 prevLsn, char tag, const TGroups& groups)
    {
        const auto ranges = MakeRanges(tag, groups);

        return Device->WriteLogRecord(MakePageRangeViews(ranges), lsn, prevLsn)
            .GetValueSync()
            .GetCode();
    }

    void
    WriteRecordOrFail(ui64 lsn, ui64 prevLsn, char tag, const TGroups& groups)
    {
        const auto ranges = MakeRanges(tag, groups);

        const auto error =
            Device->WriteLogRecord(MakePageRangeViews(ranges), lsn, prevLsn)
                .GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
    }

    // The pages that the device has read, one buffer per requested page.
    TResultOrError<TVector<TBuffer>> ReadPages(const TGroups& refs)
    {
        TVector<TBuffer> pages;

        const auto result = Device
            ->ReadPages(
                MakePageRangeViews(MakeRangeRefs(refs), DataPageSize, &pages))
            .GetValueSync();
        if (HasError(result)) {
            return result.GetError();
        }

        return pages;
    }

    TString ReadPagesOrFail(const TGroups& refs)
    {
        const auto result = ReadPages(refs);

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            result.GetError().GetCode(),
            FormatError(result.GetError()));

        return DescribePages(MakeRangeRefs(refs), result.GetResult());
    }

    TResultOrError<TJournalTail> ReadTail(
        ui64 afterLsn = 0,
        ui32 maxRecordCount = 0)
    {
        return Device->ReadJournalTail(afterLsn, maxRecordCount).GetValueSync();
    }

    ui32 AdvanceLsnLowWatermark(ui64 lsn)
    {
        return Device->AdvanceWatermark(lsn).GetValueSync().GetCode();
    }

    // Goes straight to the data device, bypassing the journal.
    TString ReadDataDevice(const TGroups& refs)
    {
        const auto rangeRefs = MakeRangeRefs(refs);
        const auto result =
            NJournalled::ReadPages(*DataDevice, rangeRefs, DataPageSize);

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            result.GetError().GetCode(),
            FormatError(result.GetError()));

        return DescribePages(rangeRefs, result.GetResult());
    }

    // Writes the pages the device held before the journal ever saw it.
    void FillDataDevice(const TGroups& groups, char tag)
    {
        const auto ranges = MakeRanges(tag, groups);

        const auto error =
            DataDevice->WritePages(MakePageRangeViews(ranges)).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
    }

    // The flush cycle is a background loop, so the tests wait for what it
    // does instead of driving it.
    void WaitUntil(std::function<bool()> predicate, TStringBuf what)
    {
        const auto deadline = TInstant::Now() + WaitTimeout;

        while (TInstant::Now() < deadline) {
            if (predicate()) {
                return;
            }

            Sleep(PollInterval);
        }

        UNIT_FAIL("timed out waiting for " << what);
    }

    void WaitForDataDevice(const TGroups& refs, TStringBuf expected)
    {
        WaitUntil(
            [&] { return ReadDataDevice(refs) == expected; },
            TStringBuilder() << "the data device to hold " << expected);
    }
};

////////////////////////////////////////////////////////////////////////////////

// A journal with room for eight pages only.
struct TTinyJournalFixture: public TFixture
{
    TTinyJournalFixture()
    {
        JournalPageCount = 8;
    }
};

// A metadata store with a single page for the records beside the two
// superblock slots: it holds one record at a time, a second one has no free
// page to be appended into.
struct TTinyMetaStoreFixture: public TFixture
{
    TTinyMetaStoreFixture()
    {
        MetaPageCount = 3;
    }
};

// A journal and a metadata store large enough for a long run of single page
// records.
struct TLargeJournalFixture: public TFixture
{
    static constexpr ui64 RecordCount = 200;

    TLargeJournalFixture()
    {
        JournalPageCount = 2 * RecordCount;
        MetaPageCount = 2 * RecordCount;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TJournalledDeviceV2StackTest)
{
    Y_UNIT_TEST_F(ShouldServeReadsFromJournal, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 2}});

        UNIT_ASSERT_VALUES_EQUAL("10:[A010,A011]", ReadPagesOrFail({{10, 2}}));

        // nothing has reached the data device - the watermark has not moved

        UNIT_ASSERT_VALUES_EQUAL("10:[----,----]", ReadDataDevice({{10, 2}}));
    }

    Y_UNIT_TEST_F(ShouldOverwritePagesOfPreviousRecords, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 4}});
        WriteRecordOrFail(2, 1, 'B', {{11, 2}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,B011,B012,A013]",
            ReadPagesOrFail({{10, 4}}));
    }

    Y_UNIT_TEST_F(ShouldMergeJournalAndDataDevice, TFixture)
    {
        // the pages the device held before the journal was given anything
        FillDataDevice({{10, 10}}, 'D');

        WriteRecordOrFail(1, 0, 'A', {{12, 3}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[D010,D011,A012,A013,A014,D015,D016,D017,D018,D019]",
            ReadPagesOrFail({{10, 10}}));

        // the response is shaped after the request, not after the sources

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[D010,D011] 14:[A014,D015]",
            ReadPagesOrFail({{10, 2}, {14, 2}}));
    }

    Y_UNIT_TEST_F(ShouldReadJournalTail, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});
        WriteRecordOrFail(2, 1, 'B', {{20, 2}});
        WriteRecordOrFail(3, 2, 'C', {{30, 1}});

        const auto response = ReadTail();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response.GetError().GetCode(),
            FormatError(response.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            "1<-0 10:[A010]; 2<-1 20:[B020,B021]; 3<-2 30:[C030]",
            DescribeRecords(response));
        UNIT_ASSERT_VALUES_EQUAL(0, response.GetResult().LsnLowWatermark);

        // the tail starts after the requested lsn

        UNIT_ASSERT_VALUES_EQUAL(
            "3<-2 30:[C030]",
            DescribeRecords(ReadTail(2)));

        // and holds no more records than asked for

        UNIT_ASSERT_VALUES_EQUAL(
            "1<-0 10:[A010]; 2<-1 20:[B020,B021]",
            DescribeRecords(ReadTail(0, 2)));
    }

    Y_UNIT_TEST_F(ShouldFlushAckedRecordsToDataDevice, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 2}});
        WriteRecordOrFail(2, 1, 'B', {{20, 2}});
        WriteRecordOrFail(3, 2, 'C', {{30, 2}});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(2));

        WaitForDataDevice({{10, 2}, {20, 2}}, "10:[A010,A011] 20:[B020,B021]");

        // the record above the watermark stays in the journal

        UNIT_ASSERT_VALUES_EQUAL("30:[----,----]", ReadDataDevice({{30, 2}}));
        UNIT_ASSERT_VALUES_EQUAL(
            "3<-2 30:[C030,C031]",
            DescribeRecords(ReadTail()));

        // and the reads see the same pages no matter where they come from

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,A011] 20:[B020,B021] 30:[C030,C031]",
            ReadPagesOrFail({{10, 2}, {20, 2}, {30, 2}}));
    }

    Y_UNIT_TEST_F(ShouldFreeJournalPagesOfFlushedRecords, TTinyJournalFixture)
    {
        // the two records fill the journal up

        WriteRecordOrFail(1, 0, 'A', {{10, 4}});
        WriteRecordOrFail(2, 1, 'B', {{20, 4}});

        // a full journal is told apart from any other refusal
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            WriteRecord(3, 2, 'C', {{30, 1}}));

        // the pages come back once the records they hold are flushed

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(2));

        WaitUntil(
            [&] { return WriteRecord(3, 2, 'C', {{30, 1}}) == S_OK; },
            "the journal pages to be freed");

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,A011,A012,A013] 30:[C030]",
            ReadPagesOrFail({{10, 4}, {30, 1}}));
    }

    Y_UNIT_TEST_F(
        ShouldFreeMetaStorePagesOfFlushedRecords,
        TTinyMetaStoreFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});

        // the journal has room for the pages, the metadata store has none
        // for the record - a full metadata store is a full journal
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            WriteRecord(2, 1, 'B', {{20, 1}}));

        // the page comes back once the record it holds is flushed

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(1));

        WaitUntil(
            [&] { return WriteRecord(2, 1, 'B', {{20, 1}}) == S_OK; },
            "the metadata store pages to be freed");

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010] 20:[B020]",
            ReadPagesOrFail({{10, 1}, {20, 1}}));
    }

    Y_UNIT_TEST_F(ShouldFlushManyRecordsInOneDeviceWrite, TLargeJournalFixture)
    {
        // a long run of records, flushable all at once: the flush is not to
        // cost a device write per record, or it cannot keep up with the
        // records coming in

        constexpr ui64 firstPageNo = 100;

        for (ui64 i = 0; i < RecordCount; ++i) {
            WriteRecordOrFail(i + 1, i, 'A', {{firstPageNo + i, 1}});
        }

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(RecordCount));

        const ui64 lastPageNo = firstPageNo + RecordCount - 1;
        WaitForDataDevice(
            {{lastPageNo, 1}},
            TStringBuilder()
                << lastPageNo << ":[" << MakeContent('A', lastPageNo) << "]");

        // every record went to the data device in the one write, as a single
        // range of pages next to each other

        const auto writes = DataDevice->GetWrites();
        UNIT_ASSERT_VALUES_EQUAL(1, writes.size());
        UNIT_ASSERT_VALUES_EQUAL(1, writes[0].size());
        UNIT_ASSERT_VALUES_EQUAL(firstPageNo, writes[0][0].FirstPageNo);
        UNIT_ASSERT_VALUES_EQUAL(RecordCount, writes[0][0].Pages.size());

        UNIT_ASSERT_VALUES_EQUAL(
            TStringBuilder()
                << firstPageNo << ":[" << MakeContent('A', firstPageNo) << "]",
            ReadDataDevice({{firstPageNo, 1}}));

        // and the journal has let go of all of them

        UNIT_ASSERT_VALUES_EQUAL("", DescribeRecords(ReadTail()));
    }

    Y_UNIT_TEST_F(ShouldRestoreUnflushedRecords, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 2}});
        WriteRecordOrFail(2, 1, 'B', {{20, 2}});

        Restart();

        // nothing has been acked, so the whole journal is still there

        UNIT_ASSERT_VALUES_EQUAL(
            "1<-0 10:[A010,A011]; 2<-1 20:[B020,B021]",
            DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,A011] 20:[B020,B021]",
            ReadPagesOrFail({{10, 2}, {20, 2}}));
        UNIT_ASSERT_VALUES_EQUAL("10:[----,----]", ReadDataDevice({{10, 2}}));

        // and the journal goes on from where it stopped

        WriteRecordOrFail(3, 2, 'C', {{30, 1}});

        UNIT_ASSERT_VALUES_EQUAL("30:[C030]", ReadPagesOrFail({{30, 1}}));
    }

    Y_UNIT_TEST_F(ShouldRestoreFlushedWatermark, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 2}});
        WriteRecordOrFail(2, 1, 'B', {{20, 2}});
        WriteRecordOrFail(3, 2, 'C', {{30, 2}});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(2));

        WaitForDataDevice({{10, 2}, {20, 2}}, "10:[A010,A011] 20:[B020,B021]");

        Restart();

        // the acked records have been dropped from the journal, the pages
        // they wrote are served by the data device now

        UNIT_ASSERT_VALUES_EQUAL(
            "3<-2 30:[C030,C031]",
            DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,A011] 20:[B020,B021] 30:[C030,C031]",
            ReadPagesOrFail({{10, 2}, {20, 2}, {30, 2}}));

        // the watermark has survived the restart

        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, AdvanceLsnLowWatermark(2));
    }

    Y_UNIT_TEST_F(ShouldRestoreFullyFlushedJournal, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 2}});
        WriteRecordOrFail(2, 1, 'B', {{20, 2}});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(2));

        WaitForDataDevice({{10, 2}, {20, 2}}, "10:[A010,A011] 20:[B020,B021]");

        Restart();

        UNIT_ASSERT_VALUES_EQUAL("", DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,A011] 20:[B020,B021]",
            ReadPagesOrFail({{10, 2}, {20, 2}}));

        // the next record chains from the restored watermark

        WriteRecordOrFail(3, 2, 'C', {{10, 1}});

        UNIT_ASSERT_VALUES_EQUAL("10:[C010,A011]", ReadPagesOrFail({{10, 2}}));
    }

    Y_UNIT_TEST_F(ShouldAnswerRetryOfIndexedRecord, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});
        WriteRecordOrFail(2, 1, 'B', {{10, 1}});

        // a retry is answered with the record the journal holds and is not
        // written again

        UNIT_ASSERT_VALUES_EQUAL(S_OK, WriteRecord(2, 1, 'B', {{10, 1}}));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, WriteRecord(1, 0, 'A', {{10, 1}}));

        UNIT_ASSERT_VALUES_EQUAL(
            "1<-0 10:[A010]; 2<-1 10:[B010]",
            DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL("10:[B010]", ReadPagesOrFail({{10, 1}}));
    }

    Y_UNIT_TEST_F(ShouldAnswerRetryOfErasedRecord, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});
        WriteRecordOrFail(2, 1, 'B', {{20, 1}});

        //
        // Advance the watermark, so that the journal flushes both records
        // and erases them. Until then a retry gets S_OK from the held record
        //

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(2));

        WaitUntil(
            [&] { return WriteRecord(1, 0, 'A', {{10, 1}}) == S_FALSE; },
            "the retry of an erased record to get S_FALSE");

        UNIT_ASSERT_VALUES_EQUAL(S_FALSE, WriteRecord(2, 1, 'B', {{20, 1}}));

        //
        // Check that the retries have changed nothing: the pages are on the
        // data device, and the next record is written as usual
        //

        UNIT_ASSERT_VALUES_EQUAL("", DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010] 20:[B020]",
            ReadPagesOrFail({{10, 1}, {20, 1}}));

        WriteRecordOrFail(3, 2, 'C', {{30, 1}});
        UNIT_ASSERT_VALUES_EQUAL("30:[C030]", ReadPagesOrFail({{30, 1}}));
    }

    Y_UNIT_TEST_F(ShouldRejectWatermarkAboveIndexedLsn, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});

        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, AdvanceLsnLowWatermark(2));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(1));
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, AdvanceLsnLowWatermark(1));
    }

    Y_UNIT_TEST_F(ShouldAckOutOfOrderRecordOnceChainCloses, TFixture)
    {
        // the record arrives before the one it chains from
        // the test keeps the pages until the write is done
        const auto ranges = MakeRanges('B', {{20, 1}});
        auto second = Device->WriteLogRecord(MakePageRangeViews(ranges), 2, 1);

        Sleep(TDuration::MilliSeconds(200));

        // it is durable, but it cannot be acked - and cannot be read - until
        // the gap in the chain is closed
        UNIT_ASSERT(!second.HasValue());
        UNIT_ASSERT_VALUES_EQUAL("20:[----]", ReadPagesOrFail({{20, 1}}));
        UNIT_ASSERT_VALUES_EQUAL("", DescribeRecords(ReadTail()));

        WriteRecordOrFail(1, 0, 'A', {{10, 1}});

        const auto error = second.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));

        UNIT_ASSERT_VALUES_EQUAL(
            "1<-0 10:[A010]; 2<-1 20:[B020]",
            DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010] 20:[B020]",
            ReadPagesOrFail({{10, 1}, {20, 1}}));
    }

    Y_UNIT_TEST_F(ShouldStopWithOutOfOrderRecordInFlight, TFixture)
    {
        //
        // Write a record before the one it chains from. The write is not
        // answered until the gap in the chain is closed. The test keeps the
        // pages until the write is done
        //

        const auto ranges = MakeRanges('B', {{20, 1}});
        auto second = Device->WriteLogRecord(MakePageRangeViews(ranges), 2, 1);

        Sleep(TDuration::MilliSeconds(200));

        UNIT_ASSERT(!second.HasValue());

        //
        // Stop the device. No new request is accepted after that, so the gap
        // is never closed. The stop must answer the waiting write itself
        //

        auto stopped = Device->Stop();

        //
        // Skip the stop in TearDown: if this stop hangs, that one hangs too,
        // and the test never reports the failure
        //

        Started = false;

        UNIT_ASSERT_C(
            stopped.Wait(TDuration::Seconds(5)),
            "the stop waits for a record that can never join the chain");

        UNIT_ASSERT(second.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, second.GetValue().GetCode());
    }

    Y_UNIT_TEST_F(ShouldRejectRecordForkingChain, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});
        WriteRecordOrFail(2, 1, 'B', {{10, 1}});

        // another record chaining from the lsn record 2 already continues
        UNIT_ASSERT_VALUES_EQUAL(
            E_INVALID_STATE,
            WriteRecord(3, 1, 'C', {{10, 1}}));

        UNIT_ASSERT_VALUES_EQUAL("10:[B010]", ReadPagesOrFail({{10, 1}}));
    }

    Y_UNIT_TEST_F(ShouldRejectInvalidLsn, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, WriteRecord(1, 1, 'A', {{10, 1}}));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, WriteRecord(1, 5, 'A', {{10, 1}}));

        UNIT_ASSERT_VALUES_EQUAL("10:[----]", ReadPagesOrFail({{10, 1}}));
    }

    Y_UNIT_TEST_F(ShouldAcceptRecordWithNoPages, TFixture)
    {
        WriteRecordOrFail(1, 0, 'A', {{10, 1}});

        // a record with no page groups at all is a chain link and nothing
        // more
        WriteRecordOrFail(2, 1, 'B', {});

        // a group that carries no pages is not - the record is rejected
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, WriteRecord(3, 2, 'C', {{20, 0}}));

        WriteRecordOrFail(3, 2, 'D', {{30, 1}});

        UNIT_ASSERT_VALUES_EQUAL(
            "1<-0 10:[A010]; 2<-1; 3<-2 30:[D030]",
            DescribeRecords(ReadTail()));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, AdvanceLsnLowWatermark(3));

        // the records are flushed in lsn order, so the last one landing on
        // the device means the one in the middle has been dealt with
        WaitForDataDevice({{30, 1}}, "30:[D030]");

        // all three are flushable at once, so they go in one write - the one
        // with no pages adds nothing to it
        const auto writes = DataDevice->GetWrites();
        UNIT_ASSERT_VALUES_EQUAL(1, writes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010] 30:[D030]",
            DescribeRanges(writes[0]));

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010] 30:[D030]",
            ReadPagesOrFail({{10, 1}, {30, 1}}));
    }

    Y_UNIT_TEST_F(ShouldRejectReadWithIntersectingRefs, TFixture)
    {
        FillDataDevice({{10, 10}}, 'D');
        WriteRecordOrFail(1, 0, 'A', {{12, 1}});

        // the same pages asked for twice - the journal would look them up
        // twice and read their content twice
        auto response = ReadPages({{10, 4}, {10, 4}});
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response.GetError().GetCode());

        // two refs that merely touch the same page
        response = ReadPages({{10, 3}, {12, 2}});
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response.GetError().GetCode());

        // nothing the journal holds is served by refs the device covers
        response = ReadPages({{10, 2}, {11, 2}});
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response.GetError().GetCode());

        // an empty ref is rejected as well
        response = ReadPages({{10, 2}, {15, 0}});
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response.GetError().GetCode());

        // the refs the request is allowed to hold still work
        UNIT_ASSERT_VALUES_EQUAL(
            "10:[D010,D011] 12:[A012] 19:[D019]",
            ReadPagesOrFail({{10, 2}, {12, 1}, {19, 1}}));
    }

    Y_UNIT_TEST_F(ShouldRejectRecordWithIntersectingGroups, TFixture)
    {
        // which group wins would come down to the order they are in
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            WriteRecord(1, 0, 'A', {{10, 4}, {12, 4}}));

        // the rejected record has left nothing behind
        UNIT_ASSERT_VALUES_EQUAL("", DescribeRecords(ReadTail()));
        UNIT_ASSERT_VALUES_EQUAL("10:[----,----]", ReadPagesOrFail({{10, 2}}));

        WriteRecordOrFail(1, 0, 'A', {{10, 2}, {20, 2}});

        UNIT_ASSERT_VALUES_EQUAL(
            "10:[A010,A011] 20:[A020,A021]",
            ReadPagesOrFail({{10, 2}, {20, 2}}));
    }
}

}   // namespace NCloud::NJournalled
