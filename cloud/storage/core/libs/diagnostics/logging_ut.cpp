#include "logging.h"

#include "critical_events.h"

#include <library/cpp/logger/null.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/logger/stream.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/string.h>
#include <util/generic/yexception.h>
#include <util/stream/str.h>
#include <util/system/event.h>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TSync : TNullLogBackend
{
    TAutoEvent Event;

    void WriteData(const TLogRecord&) override
    {
        Event.Signal();
    }
};

struct TFailingBackend : TNullLogBackend
{
    std::atomic<bool> Fail = true;
    std::atomic<ui32> Calls = 0;

    void WriteData(const TLogRecord&) override
    {
        ++Calls;
        if (Fail) {
            ythrow TSystemError(ENOSPC) << "can't write to log";
        }
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TAsyncLoggerTest)
{
    Y_UNIT_TEST(TestEnqueueOrder)
    {
        TString result;
        TStringOutput so(result);

        auto sync = std::make_shared<TSync>();
        auto backend = std::make_shared<TStreamLogBackend>(&so);

        auto logger = CreateAsyncLogger();
        logger->Start();

        UNIT_ASSERT(result.empty());

        logger->Enqueue(backend, TLOG_INFO, "Line 1\n");
        logger->Enqueue(backend, TLOG_INFO, "Line 2\n");
        logger->Enqueue(backend, TLOG_INFO, "Line 3\n");
        logger->Enqueue(sync, TLOG_INFO, "");

        sync->Event.Wait();
        UNIT_ASSERT_STRINGS_EQUAL(result, "Line 1\nLine 2\nLine 3\n");
    }

    Y_UNIT_TEST(ShouldSurviveBackendWriteErrors)
    {
        TString result;
        TStringOutput so(result);

        auto sync = std::make_shared<TSync>();
        auto backend = std::make_shared<TStreamLogBackend>(&so);
        auto failing = std::make_shared<TFailingBackend>();

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        auto errors =
            counters->GetCounter(GetCriticalEventForLogWriteError(), true);

        auto logger = CreateAsyncLogger();
        logger->Start();

        // Records after the failed one must not be lost
        logger->Enqueue(backend, TLOG_INFO, "Line 1\n");
        logger->Enqueue(failing, TLOG_INFO, "Lost 1\n");
        logger->Enqueue(failing, TLOG_INFO, "Lost 2\n");
        logger->Enqueue(backend, TLOG_INFO, "Line 2\n");
        logger->Enqueue(sync, TLOG_INFO, "");

        sync->Event.Wait();
        UNIT_ASSERT_STRINGS_EQUAL(result, "Line 1\nLine 2\n");
        UNIT_ASSERT_VALUES_EQUAL(2, failing->Calls.load());
        UNIT_ASSERT_VALUES_EQUAL(2, errors->Val());

        // The logger thread is still alive and the backend recovers
        failing->Fail = false;
        logger->Enqueue(failing, TLOG_INFO, "Line 3\n");
        logger->Enqueue(backend, TLOG_INFO, "Line 4\n");
        logger->Enqueue(sync, TLOG_INFO, "");

        sync->Event.Wait();
        UNIT_ASSERT_STRINGS_EQUAL(result, "Line 1\nLine 2\nLine 4\n");
        UNIT_ASSERT_VALUES_EQUAL(3, failing->Calls.load());
        UNIT_ASSERT_VALUES_EQUAL(2, errors->Val());

        logger->Stop();
    }
}

}   // namespace NCloud
