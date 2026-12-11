#include "critical_events.h"

#include "critical_events_init.h"
#include "critical_events_ut_helpers.h"

#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/stats_handler.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <memory>

#if defined(_unix_) && !defined(NDEBUG)
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#endif

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NMonitoring;

constexpr TStringBuf AppCriticalEventsComponent = "server";
constexpr TStringBuf VolumeCriticalEventsComponent = "critical_events";

TIntrusivePtr<TDynamicCounters> FindNestedGroup(
    TDynamicCountersPtr root,
    std::initializer_list<std::pair<TString, TString>> path)
{
    auto group = root;
    for (const auto& [key, value] : path) {
        group = group->FindSubgroup(key, value);
        if (!group) {
            return nullptr;
        }
    }
    return group;
}

// Resolves the per-disk counter group under component=critical_events.
TIntrusivePtr<TDynamicCounters> FindVolumeGroup(
    TDynamicCountersPtr volumeCriticalEventsGroup,
    const TVolumeLabels& v)
{
    return FindNestedGroup(
        volumeCriticalEventsGroup,
        {{"volume", v.DiskId}, {"cloud", v.CloudId}, {"folder", v.FolderId}});
}

TString GetVolumeSensorName()
{
    return GetVolumeCriticalEventForBlockDigestMismatchInBlob();
}

TString GetAppSensorName()
{
    return GetAppCriticalEventForBlockDigestMismatchInBlob();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCriticalEventsTest)
{
    void DoShouldEagerlyInitCriticalEventsCounters(
        NProto::EVolumeCriticalEventsReportingMode reportingMode)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(reportingMode);

        InitCriticalEventsCounter(criticalEventsGroup);

        // No Report has been called yet.

        auto assertInitialized = [&](const TString& sensorName)
        {
            auto msg = Sprintf(
                "reportingMode=%s, sensor=%s",
                NProto::EVolumeCriticalEventsReportingMode_Name(reportingMode)
                    .c_str(),
                sensorName.c_str());

            auto counter = criticalEventsGroup->FindCounter(sensorName);

            UNIT_ASSERT_C(counter, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(0, counter->Val(), msg);
        };

#define ASSERT_CRITICAL_EVENT_COUNTER_INITIALIZED(name)                        \
    assertInitialized(GetCriticalEventFor##name());
        // ASSERT_CRITICAL_EVENT_COUNTER_INITIALIZED

        BLOCKSTORE_CRITICAL_EVENTS(ASSERT_CRITICAL_EVENT_COUNTER_INITIALIZED)
        BLOCKSTORE_DISK_AGENT_CRITICAL_EVENTS(
            ASSERT_CRITICAL_EVENT_COUNTER_INITIALIZED)
        BLOCKSTORE_IMPOSSIBLE_EVENTS(ASSERT_CRITICAL_EVENT_COUNTER_INITIALIZED)

#undef ASSERT_CRITICAL_EVENT_COUNTER_INITIALIZED
    }

    // InitCriticalEventsCounter eagerly initializes own
    // AppCriticalEvents/<event> counters (value 0) despite
    // TDiagnosticsConfig::VolumeCriticalEventsReportingMode
    // so they keep show up in monitoring before any event is reported.
    Y_UNIT_TEST(ShouldEagerlyInitCriticalEventsCounters)
    {
        DoShouldEagerlyInitCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::APP_ONLY);
        DoShouldEagerlyInitCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        DoShouldEagerlyInitCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::VOLUME_ONLY);
    }

    Y_UNIT_TEST(ShouldDisableImpossibleEventCrashesOnlyWithinTestScope)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto counters = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        {
            const auto outerAbortGuard =
                DisableImpossibleEventsAbortForCurrentTest();
            {
                const auto abortGuard =
                    DisableImpossibleEventsAbortForCurrentTest();

                const auto message = ReportBug(
                    "Expected impossible event",
                    {{"test", "expected"}});
                UNIT_ASSERT_STRING_CONTAINS(message, GetCriticalEventForBug());
                UNIT_ASSERT_STRING_CONTAINS(
                    message,
                    "Expected impossible event");
                UNIT_ASSERT_VALUES_EQUAL(
                    1,
                    counters->GetCounter(GetCriticalEventForBug(), true)
                        ->Val());
            }

            ReportBug(
                "Expected event after nested guard",
                {{"test", "expected"}});
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                counters->GetCounter(GetCriticalEventForBug(), true)->Val());
        }
    }

    Y_UNIT_TEST(ShouldKeepAbortsDisabledUntilLastGuardIsDestroyed)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto counters = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(counters);

        auto firstGuard = std::unique_ptr<TImpossibleEventsAbortGuard>(
            new TImpossibleEventsAbortGuard(
                DisableImpossibleEventsAbortForCurrentTest()));
        const auto secondGuard = DisableImpossibleEventsAbortForCurrentTest();

        firstGuard.reset();
        ReportBug("Expected event while second guard is active");
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            counters->GetCounter(GetCriticalEventForBug(), true)->Val());
    }

#if defined(_unix_) && !defined(NDEBUG)
    Y_UNIT_TEST(ShouldAbortOnImpossibleEventWithMessageAndParams)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        const pid_t child = fork();
        UNIT_ASSERT(child >= 0);
        if (!child) {
            const rlimit coreLimit = {0, 0};
            if (setrlimit(RLIMIT_CORE, &coreLimit) != 0) {
                _exit(1);
            }
            std::signal(SIGABRT, SIG_DFL);
            {
                const auto abortGuard =
                    DisableImpossibleEventsAbortForCurrentTest();
                ReportBug("Expected impossible event", {{"test", "expected"}});
            }
            ReportBug("Impossible event", {{"key", "value"}});
            _exit(0);
        }

        int status = 0;
        pid_t waited;
        do {
            waited = waitpid(child, &status, 0);
        } while (waited == -1 && errno == EINTR);
        UNIT_ASSERT_VALUES_EQUAL(child, waited);
        UNIT_ASSERT(WIFSIGNALED(status));
        UNIT_ASSERT_VALUES_EQUAL(SIGABRT, WTERMSIG(status));
    }
#endif
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeCriticalEventsTest)
{
    void DoShouldEagerlyInitAppCriticalEventsCounters(
        NProto::EVolumeCriticalEventsReportingMode reportingMode,
        bool shouldInit)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;
        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(reportingMode);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        // No Report has been called yet.

        auto assertInitialized = [&](const TString& sensorName)
        {
            auto msg = Sprintf(
                "reportingMode=%s, sensor=%s",
                NProto::EVolumeCriticalEventsReportingMode_Name(reportingMode)
                    .c_str(),
                sensorName.c_str());

            auto counter = criticalEventsGroup->FindCounter(sensorName);
            if (shouldInit) {
                UNIT_ASSERT_C(counter, msg);
                UNIT_ASSERT_VALUES_EQUAL_C(0, counter->Val(), msg);
            } else {
                UNIT_ASSERT_C(!counter, msg);
            }
        };

#define ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED(name)                    \
    assertInitialized(GetAppCriticalEventFor##name());
        // ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED

        BLOCKSTORE_VOLUME_CRITICAL_EVENTS(
            ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED)

#undef ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED
    }

    // InitCriticalEventsCounter/InitVolumeCriticalEventsCounter should
    // eagerly initialize the per-host AppCriticalEvents/<event>
    // counters (value 0) for disk critical events only with
    // TDiagnosticsConfig::VolumeCriticalEventsReportingMode != VOLUME_ONLY
    // so they keep show up in monitoring before any event is reported.
    Y_UNIT_TEST(ShouldEagerlyInitAppCriticalEventsCounters)
    {
        DoShouldEagerlyInitAppCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::APP_ONLY,
            /*shouldInit=*/true);
        DoShouldEagerlyInitAppCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::ALL,
            /*shouldInit=*/true);
        DoShouldEagerlyInitAppCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::VOLUME_ONLY,
            /*shouldInit=*/false);
    }

    void DoShouldReportCriticalEventsAccordingToReportingMode(
        NProto::EVolumeCriticalEventsReportingMode reportingMode,
        bool shouldReportApp,
        bool shouldReportVolume)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(reportingMode);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v, "some msg");

        auto msg = Sprintf(
            "reportingMode=%s",
            NProto::EVolumeCriticalEventsReportingMode_Name(reportingMode)
                .c_str());

        auto appCounter = criticalEventsGroup->FindCounter(GetAppSensorName());
        if (shouldReportApp) {
            UNIT_ASSERT_C(appCounter, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(1, appCounter->Val(), msg);
        } else {
            UNIT_ASSERT_C(!appCounter, msg);
        }

        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        auto volumeCounter =
            volumeGroup ? volumeGroup->FindCounter(GetVolumeSensorName())
                        : nullptr;
        if (shouldReportVolume) {
            UNIT_ASSERT_C(volumeCounter, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(1, volumeCounter->Val(), msg);
        } else {
            UNIT_ASSERT_C(!volumeCounter, msg);
        }
    }

    Y_UNIT_TEST(ShouldReportCriticalEventsAccordingToReportingMode)
    {
        DoShouldReportCriticalEventsAccordingToReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::APP_ONLY,
            /*shouldReportApp=*/true,
            /*shouldReportVolume=*/false);
        DoShouldReportCriticalEventsAccordingToReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL,
            /*shouldReportApp=*/true,
            /*shouldReportVolume=*/true);
        DoShouldReportCriticalEventsAccordingToReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::VOLUME_ONLY,
            /*shouldReportApp=*/false,
            /*shouldReportVolume=*/true);
    }

    // Per-disk GAUGE counters are emitted by the shadow-swap publish,
    // while the per-host AppCriticalEvents/* counter is bumped synchronously
    Y_UNIT_TEST(ShouldEmitPerDiskCountersForVolumeCriticalEvents)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        auto ret1 = ReportBlockDigestMismatchInBlob(v, "some msg");

        ReportBlockDigestMismatchInBlob(v, "some msg");

        // The returned log line carries the per-disk prefix.
        UNIT_ASSERT_STRING_CONTAINS(ret1, "disk-1");
        UNIT_ASSERT_STRING_CONTAINS(ret1, "cloud-1");
        UNIT_ASSERT_STRING_CONTAINS(ret1, "folder-1");

        // Before the flush the per-disk GAUGE is not yet materialized:
        // the hot path only bumps the Unpublished accumulator.
        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(
            !volumeGroup || !volumeGroup->FindCounter(GetVolumeSensorName()));

        // Per-host counter is bumped synchronously.
        auto appCounter = criticalEventsGroup->FindCounter(GetAppSensorName());
        UNIT_ASSERT(appCounter);

        UNIT_ASSERT_VALUES_EQUAL(2, appCounter->Val());

        // Flush materializes and writes the GAUGE.
        handler->UpdateStats(true);

        volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter = volumeGroup->FindCounter(GetVolumeSensorName());
        UNIT_ASSERT(volumeCounter);

        UNIT_ASSERT_VALUES_EQUAL(2, volumeCounter->Val());

        // Per-host counter is not changed after update/publish.
        UNIT_ASSERT_VALUES_EQUAL(2, appCounter->Val());
    }

    // The publish only runs when updateIntervalFinished is true
    Y_UNIT_TEST(ShouldPublishOnlyOnIntervalFinished)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v, "some msg");

        // Tick without the interval finished -> no publish.
        handler->UpdateStats(false);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(
            !volumeGroup || !volumeGroup->FindCounter(GetVolumeSensorName()));

        // Interval finished -> publish writes 1.
        handler->UpdateStats(true);

        volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter = volumeGroup->FindCounter(GetVolumeSensorName());
        UNIT_ASSERT(volumeCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter->Val());
    }

    // The publish materializes only affected metrics
    Y_UNIT_TEST(ShouldNotCreateUnaffectedEventsMetricsOnPublish)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v, "some msg");

        // Interval finished -> publish affected metric
        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter = volumeGroup->FindCounter(GetVolumeSensorName());
        UNIT_ASSERT(volumeCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter->Val());

        // No unaffected metrics are materialized
        UNIT_ASSERT(!volumeGroup->FindCounter(
            GetVolumeCriticalEventForMigrationFailed()));
        UNIT_ASSERT(!volumeGroup->FindCounter(
            GetVolumeCriticalEventForMirroredDiskMajorityChecksumMismatch()));
        UNIT_ASSERT(!volumeGroup->FindCounter(
            GetVolumeCriticalEventForOverlappingRequestsDetected()));
    }

    // GAUGE semantics: with no new events the next flush resets to 0
    Y_UNIT_TEST(ShouldResetToZeroAfterFlushWithNoNewEvents)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v, "some msg");
        ReportBlockDigestMismatchInBlob(v, "some msg");

        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter = volumeGroup->FindCounter(GetVolumeSensorName());
        UNIT_ASSERT(volumeCounter);

        UNIT_ASSERT_VALUES_EQUAL(2, volumeCounter->Val());

        // No new events -> Unpublished is 0 -> GAUGE set back to 0.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, volumeCounter->Val());
    }

    // Counters are distinct per disk.
    // Per-host counters contain summary
    Y_UNIT_TEST(ShouldKeepDistinctCountersPerDisk)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v1{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        const TVolumeLabels v2{
            .DiskId = "disk-2",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v1, "some msg 1");
        ReportBlockDigestMismatchInBlob(v1, "some msg 1");
        ReportBlockDigestMismatchInBlob(v2, "some msg 2");

        handler->UpdateStats(true);

        UNIT_ASSERT_VALUES_EQUAL(
            2,
            FindVolumeGroup(volumeCriticalEventsGroup, v1)
                ->FindCounter(GetVolumeSensorName())
                ->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            FindVolumeGroup(volumeCriticalEventsGroup, v2)
                ->FindCounter(GetVolumeSensorName())
                ->Val());

        // Per-host counter should contain summary
        auto appCounter = criticalEventsGroup->FindCounter(GetAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(3, appCounter->Val());
    }

    // Events fired before CountersRoot is set must accumulate in
    // Unpublished and be published once the root becomes available
    Y_UNIT_TEST(ShouldAccumulateEventsBeforeCountersRootInitialized)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        // NOTE: InitVolumeCriticalEventsCounter is intentionally deferred.
        InitCriticalEventsCounter(criticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        // CountersRoot is null -> entry created with Exported=null,
        // Internal accumulates to 3.
        for (int i = 0; i < 3; ++i) {
            ReportBlockDigestMismatchInBlob(v, "some msg");
        }

        // Root becomes available -> the next flush lazily materializes
        // Exported and writes the accumulated value.
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);
        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter = volumeGroup->FindCounter(GetVolumeSensorName());
        UNIT_ASSERT(volumeCounter);

        UNIT_ASSERT_VALUES_EQUAL(3, volumeCounter->Val());

        // Per-host counter reflects the dual emission (3 synchronous Inc()'s).
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            criticalEventsGroup->FindCounter(GetAppSensorName())->Val());

        // One more event (Published is now non-null, Unpublished -> 1)
        // is flushed on the next tick.
        ReportBlockDigestMismatchInBlob(v, "some msg");
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter->Val());
    }

    // The next two tests report AppImpossibleEvents, which causes crash in
    // debug builds ('debug', 'relwithdebinfo'), but they shall be executed
    // within sanitizer builds (which are 'release' builds)
#ifdef NDEBUG
    // A null labels pointer should report the bug and preserve the original
    // critical event.
    Y_UNIT_TEST(ShouldGracefullyReportNullVolumeLabels)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        auto bugCounter =
            criticalEventsGroup->FindCounter(GetCriticalEventForBug());
        UNIT_ASSERT(bugCounter);
        bugCounter->Set(0);
        UNIT_ASSERT_VALUES_EQUAL(0, bugCounter->Val());

        const TVolumeLabelsConstPtr volumeLabels;
        const auto logMessage =
            ReportBlockDigestMismatchInBlob(volumeLabels, "some msg");

        UNIT_ASSERT_VALUES_EQUAL(1, bugCounter->Val());

        auto appCounter = criticalEventsGroup->FindCounter(GetAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, appCounter->Val());

        UNIT_ASSERT_STRING_CONTAINS(logMessage, "disk:<nullptr>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "cloud:<empty>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "folder:<empty>");

        handler->UpdateStats(true);

        // No metrics must be created for empty diskId
        UNIT_ASSERT(volumeCriticalEventsGroup->ReadSnapshot().empty());
    }

    // An empty diskId should report the bug and preserve the original critical
    // event.
    Y_UNIT_TEST(ShouldGracefullyReportEmptyDiskId)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        auto bugCounter =
            criticalEventsGroup->FindCounter(GetCriticalEventForBug());
        UNIT_ASSERT(bugCounter);
        bugCounter->Set(0);
        UNIT_ASSERT_VALUES_EQUAL(0, bugCounter->Val());

        const TVolumeLabels volumeLabels;
        const auto logMessage =
            ReportBlockDigestMismatchInBlob(volumeLabels, "some msg");

        UNIT_ASSERT_VALUES_EQUAL(1, bugCounter->Val());

        auto appCounter = criticalEventsGroup->FindCounter(GetAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, appCounter->Val());

        UNIT_ASSERT_STRING_CONTAINS(logMessage, "disk:<empty>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "cloud:<empty>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "folder:<empty>");

        handler->UpdateStats(true);

        // No metrics must be created for empty diskId
        UNIT_ASSERT(volumeCriticalEventsGroup->ReadSnapshot().empty());
    }
#endif   // NDEBUG

    // All Report...() overloads works
    Y_UNIT_TEST(ShouldProperlyImplementAllReportOverloads)
    {
        TBlockstoreCriticalEventsReportingGuard criticalEventsTestGuard;

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup =
            root->GetSubgroup("component", AppCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TString diskId = "disk-1";
        const TString cloudId = "cloud-1";
        const TString folderId = "folder-1";

        const TString msg = "some msg";
        const auto params = TCritEventParams{{"a", "1"}, {"b", "2"}};

        // Report...(TString, TString, TString, ...)
        {
            ReportBlockDigestMismatchInBlob(diskId, cloudId, folderId);
            ReportBlockDigestMismatchInBlob(diskId, cloudId, folderId, msg);
            ReportBlockDigestMismatchInBlob(diskId, cloudId, folderId, params);
            ReportBlockDigestMismatchInBlob(
                diskId,
                cloudId,
                folderId,
                msg,
                params);
        }

        // Report...(TVolumeLabels, ...)
        {
            const auto v = TVolumeLabels{
                .DiskId = diskId,
                .CloudId = cloudId,
                .FolderId = folderId};

            ReportBlockDigestMismatchInBlob(v);
            ReportBlockDigestMismatchInBlob(v, msg);
            ReportBlockDigestMismatchInBlob(v, params);
            ReportBlockDigestMismatchInBlob(v, msg, params);
        }

        // Report...(TVolumeLabelsConstPtr, ...)
        {
            const auto v = MakeVolumeLabels(diskId, cloudId, folderId);

            ReportBlockDigestMismatchInBlob(v);
            ReportBlockDigestMismatchInBlob(v, msg);
            ReportBlockDigestMismatchInBlob(v, params);
            ReportBlockDigestMismatchInBlob(v, msg, params);
        }

        const auto v = TVolumeLabels{
            .DiskId = diskId,
            .CloudId = cloudId,
            .FolderId = folderId};

        // Per-host counter should contain summary immediately.
        auto appCounter = criticalEventsGroup->FindCounter(GetAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(12, appCounter->Val());

        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter = volumeGroup->FindCounter(GetVolumeSensorName());
        UNIT_ASSERT(volumeCounter);

        UNIT_ASSERT_VALUES_EQUAL(12, volumeCounter->Val());

        // Per-host counter is not changed after update/publish.
        UNIT_ASSERT_VALUES_EQUAL(12, appCounter->Val());
    }
}

}   // namespace NCloud::NBlockStore
