#include "config_initializer.h"
#include "options.h"

#include <cloud/storage/core/libs/common/affinity.h>

#include <library/cpp/getopt/small/last_getopt.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/stream/file.h>
#include <util/string/printf.h>

#include <iterator>
#include <numeric>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TOptionsYdb
    : public TOptionsYdbBase
{
    void Parse(int argc, char** argv) override
    {
        NLastGetopt::TOptsParseResultException(&Opts, argc, argv);
    }
};

TOptionsYdbBasePtr CreateOptions()
{
    return std::make_shared<TOptionsYdb>();
}

////////////////////////////////////////////////////////////////////////////////

struct TConfigInitializerYdb
    : public TConfigInitializerYdbBase
{
    explicit TConfigInitializerYdb(TOptionsYdbBasePtr options)
        : TConfigInitializerYdbBase(std::move(options))
    {}

    using TConfigInitializerYdbBase::ApplySystemTabletBackupPath;

    void ApplyCustomCMSConfigs(const NKikimrConfig::TAppConfig&) override
    {}
};

////////////////////////////////////////////////////////////////////////////////

TVector<ui32> MakeCpus(ui32 count)
{
    TVector<ui32> cpus(count);
    std::iota(cpus.begin(), cpus.end(), 0);
    return cpus;
}

TAffinity TakeFirstAllowedCores(size_t count)
{
    const auto current = TAffinity::Current();
    const auto& allowedCores = current.GetCores();
    UNIT_ASSERT_GE(allowedCores.size(), count);
    return TAffinity({allowedCores.begin(), allowedCores.begin() + count});
}

NKikimrConfig::TActorSystemConfig InitActorSystemConfig(
    const TString& sysConfigStr,
    ui32 availableCpuCoresPercentage,
    size_t availableCores)
{
    TTempDir dir;
    auto sysConfigPath = dir.Path() / "nbs-sys.txt";
    TOFStream(sysConfigPath.GetPath()).Write(sysConfigStr);

    auto options = CreateOptions();
    options->SysConfig = sysConfigPath.GetPath();
    options->ActorSystemAvailableCpuCoresPercentage =
        availableCpuCoresPercentage;

    TAffinityGuard affinityGuard(TakeFirstAllowedCores(availableCores));

    auto ci = TConfigInitializerYdb(std::move(options));
    ci.InitKikimrConfig();
    return ci.KikimrConfig->GetActorSystemConfig();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TConfigInitializerTest)
{
    Y_UNIT_TEST(ShouldIgnoreUnknownFieldsInStaticConfigs)
    {
        auto configStr = R"(
            NoSuchField: "x"
        )";

        TTempDir dir;
        auto configPath = dir.Path() / "component.txt";

        TOFStream(configPath.GetPath()).Write(configStr);

        auto options = CreateOptions();

        // clang-format off
        options->LogConfig                =
        options->SysConfig                =
        options->DomainsConfig            =
        options->NameServiceConfig        =
        options->DynamicNameServiceConfig =
        options->AuthConfig               =
        options->KikimrFeaturesConfig     =
        options->SharedCacheConfig        =
        options->ImmediateControlsConfig  =
        options->InterconnectConfig       =
        options->BlobStorageConfig        =
        options->MonitoringConfig         = configPath.GetPath();
        // clang-format on

        auto ci = TConfigInitializerYdb(std::move(options));

        UNIT_ASSERT_NO_EXCEPTION(ci.InitKikimrConfig());
    }

    Y_UNIT_TEST(ShouldIgnoreUnknownFieldsInCmsConfigs)
    {
        auto configStr = R"(
            NoSuchField: "x"
        )";

        auto options = CreateOptions();
        auto ci = TConfigInitializerYdb(std::move(options));
        ci.KikimrConfig = std::make_shared<NKikimrConfig::TAppConfig>();

        UNIT_ASSERT_NO_EXCEPTION(ci.ApplyActorSystemConfig(configStr));
        UNIT_ASSERT_NO_EXCEPTION(ci.ApplyInterconnectConfig(configStr));
        UNIT_ASSERT_NO_EXCEPTION(ci.ApplyAuthConfig(configStr));
        UNIT_ASSERT_NO_EXCEPTION(ci.ApplyLogConfig(configStr));
        UNIT_ASSERT_NO_EXCEPTION(ci.ApplyMonitoringConfig(configStr));
    }

    Y_UNIT_TEST(ShouldLoadSysConfig)
    {
        auto sysConfigStr = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
            }
            Executor {
                Type: BASIC
                Threads: 2
                Name: "User"
            }
            Executor {
                Type: BASIC
                Threads: 3
                Name: "Batch"
            }
            Executor {
                Type: IO
                Threads: 4
                Name: "IO"
            }
            Executor {
                Type: BASIC
                Threads: 5
                Name: "IC"
            }
        )";

        TTempDir dir;
        auto sysConfigPath = dir.Path() / "nbs-sys.txt";
        TOFStream(sysConfigPath.GetPath()).Write(sysConfigStr);

        auto options = CreateOptions();
        options->SysConfig = sysConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitKikimrConfig();

        const auto& actualConfig = ci.KikimrConfig->GetActorSystemConfig();
        UNIT_ASSERT_VALUES_EQUAL(5, actualConfig.GetExecutor().size());
        UNIT_ASSERT_VALUES_EQUAL(1, actualConfig.GetExecutor(0).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(2, actualConfig.GetExecutor(1).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(3, actualConfig.GetExecutor(2).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(4, actualConfig.GetExecutor(3).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(5, actualConfig.GetExecutor(4).GetThreads());
    }

    void TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
        ui32 systemThreads,
        ui32 userThreads,
        ui32 batchThreads,
        ui32 ioThreads,
        ui32 icThreads,
        ui32 expectedSystemThreads,
        ui32 expectedUserThreads,
        ui32 expectedBatchThreads,
        ui32 expectedIoThreads,
        ui32 expectedIcThreads,
        ui32 totalCores,
        ui32 availableCoresPercentage)
    {
        auto sysConfigStr = Sprintf(
            R"(
                Executor {
                    Type: BASIC
                    Threads: %u
                    Name: "System"
                }
                Executor {
                    Type: BASIC
                    Threads: %u
                    Name: "User"
                }
                Executor {
                    Type: BASIC
                    Threads: %u
                    Name: "Batch"
                }
                Executor {
                    Type: IO
                    Threads: %u
                    Name: "IO"
                }
                Executor {
                    Type: BASIC
                    Threads: %u
                    Name: "IC"
                }
            )",
            systemThreads,
            userThreads,
            batchThreads,
            ioThreads,
            icThreads);

        TTempDir dir;
        auto sysConfigPath = dir.Path() / "nbs-sys.txt";
        TOFStream(sysConfigPath.GetPath()).Write(sysConfigStr);

        auto options = CreateOptions();
        options->SysConfig = sysConfigPath.GetPath();

        char programName[] = "./program";
        char flagName[] = "--actor-system-available-cpu-cores-percentage";
        TString availableCpuCoresPercentageStr =
            TStringBuilder() << availableCoresPercentage;
        char* argv[] = {
            programName,
            flagName,
            availableCpuCoresPercentageStr.begin(),
        };
        options->Parse(3, argv);
        UNIT_ASSERT_VALUES_EQUAL(
            availableCoresPercentage,
            options->ActorSystemAvailableCpuCoresPercentage);

        TVector<ui8> totalCoresVec;
        for (ui8 i = 0; i < totalCores; i++) {
            totalCoresVec.push_back(i);
        }
        TAffinity affinity(totalCoresVec);
        TAffinityGuard affinityGuard(affinity);

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitKikimrConfig();

        const auto& actualConfig = ci.KikimrConfig->GetActorSystemConfig();
        UNIT_ASSERT_VALUES_EQUAL(5, actualConfig.GetExecutor().size());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedSystemThreads,
            actualConfig.GetExecutor(0).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedUserThreads,
            actualConfig.GetExecutor(1).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedBatchThreads,
            actualConfig.GetExecutor(2).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedIoThreads,
            actualConfig.GetExecutor(3).GetThreads());
        UNIT_ASSERT_VALUES_EQUAL(
            expectedIcThreads,
            actualConfig.GetExecutor(4).GetThreads());
    }

    Y_UNIT_TEST(ShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores)
    {
        // Skip the test. See #4998 issue for details.
        // TODO(svartmetal): fix the test
        return;

        // should not affect configuration with available cores percentage set
        // to zero
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            12, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            12, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            36,                // availableCores
            0                  // availableCoresPercentage
        );
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            12, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            12, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            36,                // availableCores
            100                // availableCoresPercentage
        );
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            12, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            6,   6, 1, 1,  6,  // System, User, Batch, IO, IC
            36,                // availableCores
            50                 // availableCoresPercentage
        );
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            10, 10, 1, 1, 10,  // System, User, Batch, IO, IC
            10, 10, 1, 1, 10,  // System, User, Batch, IO, IC
            58,                // availableCores
            50                 // availableCoresPercentage
        );
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            10, 10, 1, 1, 10,  // System, User, Batch, IO, IC
            7,   7, 1, 1,  7,  // System, User, Batch, IO, IC
            40,                // availableCores
            50                 // availableCoresPercentage
        );
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            10, 10, 1, 1, 10,  // System, User, Batch, IO, IC
            6,   6, 1, 1,  6,  // System, User, Batch, IO, IC
            32,                // availableCores
            50                 // availableCoresPercentage
        );
        // should not set thread count to zero
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            1, 1, 1, 1, 1,  // System, User, Batch, IO, IC
            1, 1, 1, 1, 1,  // System, User, Batch, IO, IC
            1,              // availableCores
            1               // availableCoresPercentage
        );
        // should not affect configuration with non equal-sized
        // System, User, IC thread pools
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            11, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            11, 12, 1, 1, 12,  // System, User, Batch, IO, IC
            36,                // availableCores
            50                 // availableCoresPercentage
        );
        // should not affect configuration with non equal-sized
        // System, User, IC thread pools
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            12, 12, 1, 1, 11,  // System, User, Batch, IO, IC
            12, 12, 1, 1, 11,  // System, User, Batch, IO, IC
            36,                // availableCores
            50                 // availableCoresPercentage
        );
        // should not affect configuration with non equal-sized
        // System, User, IC thread pools
        TestShouldAdjustActorSystemThreadsAccordingToAvailableCpuCores(
            12, 11, 1, 1, 11,  // System, User, Batch, IO, IC
            12, 11, 1, 1, 11,  // System, User, Batch, IO, IC
            36,                // availableCores
            50                 // availableCoresPercentage
        );
    }

    Y_UNIT_TEST(ShouldAdjustAutoConfigCpuCountAccordingToAvailableCpuCores)
    {
        constexpr size_t AvailableCores = 4;

        const TString autoConfigWithCpuCount = R"(
            UseAutoConfig: true
            CpuCount: 32
            NodeType: HYBRID
            UseSharedThreads: true
            ActorSystemProfile: LOW_LATENCY
        )";
        const TString autoConfigWithoutCpuCount = R"(
            UseAutoConfig: true
            NodeType: HYBRID
        )";

        auto config =
            InitActorSystemConfig(autoConfigWithCpuCount, 0, AvailableCores);
        UNIT_ASSERT_VALUES_EQUAL(32, config.GetCpuCount());

        config =
            InitActorSystemConfig(autoConfigWithoutCpuCount, 0, AvailableCores);
        UNIT_ASSERT(!config.HasCpuCount());

        config =
            InitActorSystemConfig(autoConfigWithCpuCount, 100, AvailableCores);
        UNIT_ASSERT_VALUES_EQUAL(4, config.GetCpuCount());
        UNIT_ASSERT(config.GetUseAutoConfig());
        UNIT_ASSERT_EQUAL(
            NKikimrConfig::TActorSystemConfig::HYBRID,
            config.GetNodeType());
        UNIT_ASSERT(config.GetUseSharedThreads());
        UNIT_ASSERT_EQUAL(
            NKikimrConfig::TActorSystemConfig::LOW_LATENCY,
            config.GetActorSystemProfile());
        UNIT_ASSERT_VALUES_EQUAL(0, config.ExecutorSize());

        config = InitActorSystemConfig(
            autoConfigWithoutCpuCount,
            50,
            AvailableCores);
        UNIT_ASSERT_VALUES_EQUAL(2, config.GetCpuCount());

        config = InitActorSystemConfig(
            autoConfigWithoutCpuCount,
            30,
            AvailableCores);
        UNIT_ASSERT_VALUES_EQUAL(2, config.GetCpuCount());

        // should not set cpu count to zero
        config =
            InitActorSystemConfig(autoConfigWithoutCpuCount, 1, AvailableCores);
        UNIT_ASSERT_VALUES_EQUAL(1, config.GetCpuCount());
    }

    Y_UNIT_TEST(ShouldNotSetCpuCountForManualActorSystemConfig)
    {
        const TString manualConfig = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "User"
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "IC"
            }
        )";

        const auto config = InitActorSystemConfig(manualConfig, 100, 4);

        // YDB switches to auto config whenever CpuCount is present
        UNIT_ASSERT(!config.HasCpuCount());
        UNIT_ASSERT(!config.GetUseAutoConfig());
        UNIT_ASSERT_VALUES_EQUAL(3, config.ExecutorSize());
        for (const auto& executor: config.GetExecutor()) {
            UNIT_ASSERT_VALUES_EQUAL(2, executor.GetThreads());
        }
    }

    Y_UNIT_TEST(ShouldExcludeCpusFromActorSystem)
    {
        const TString sysConfig = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "User"
                Affinity {
                    CpuList: "0-7"
                    ExcludeCpuList: "0"
                }
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "IC"
                Affinity {
                    CpuList: "2-3,16-31"
                }
            }
            Scheduler {
                Resolution: 2048
            }
        )";

        TTempDir dir;
        auto sysConfigPath = dir.Path() / "nbs-sys.txt";
        TOFStream(sysConfigPath.GetPath()).Write(sysConfig);

        auto options = CreateOptions();
        options->SysConfig = sysConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitKikimrConfig();

        const auto allowedCpus = MakeCpus(32);

        UNIT_ASSERT(
            !HasError(ci.ExcludeCpusFromActorSystem({}, allowedCpus, 0)));

        const auto& config = ci.KikimrConfig->GetActorSystemConfig();
        UNIT_ASSERT(!config.GetExecutor(0).HasAffinity());

        //
        // 29 CPUs stay for the actor system
        //

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ci.ExcludeCpusFromActorSystem({4, 5, 20}, allowedCpus, 30)
                .GetCode());
        UNIT_ASSERT(!config.GetExecutor(0).HasAffinity());

        UNIT_ASSERT(!HasError(
            ci.ExcludeCpusFromActorSystem({4, 5, 20}, allowedCpus, 29)));

        UNIT_ASSERT_VALUES_EQUAL(3, config.ExecutorSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "4,5,20",
            config.GetExecutor(0).GetAffinity().GetExcludeCpuList());
        UNIT_ASSERT_VALUES_EQUAL(
            "0,4,5,20",
            config.GetExecutor(1).GetAffinity().GetExcludeCpuList());
        UNIT_ASSERT_VALUES_EQUAL(
            "4,5,20",
            config.GetExecutor(2).GetAffinity().GetExcludeCpuList());

        //
        // Check that the scheduler affinity is not changed
        //

        UNIT_ASSERT(!config.GetScheduler().HasAffinity());

        //
        // Check that the thread counts are not changed: the cores percentage
        // is not set
        //

        for (const auto& executor: config.GetExecutor()) {
            UNIT_ASSERT_VALUES_EQUAL(1, executor.GetThreads());
        }
    }

    Y_UNIT_TEST(ShouldNotExcludeCpusFromUnsupportedActorSystemConfig)
    {
        const TString withPlacement = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "IC"
                Placement: 0
            }
            Scheduler {
                Resolution: 2048
            }
        )";

        const TString withAutoConfig = R"(
            UseAutoConfig: true
        )";

        const TString withCpuCount = R"(
            CpuCount: 8
        )";

        const TString withNodeType = R"(
            NodeType: COMPUTE
        )";

        const TString withNoCpusLeft = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
                Affinity {
                    CpuList: "0-31"
                }
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "IC"
                Affinity {
                    CpuList: "1-3,18"
                    ExcludeCpuList: "1"
                }
            }
            Scheduler {
                Resolution: 2048
            }
        )";

        const TVector<std::pair<TString, EWellKnownResultCodes>> sysConfigs = {
            {withPlacement, E_NOT_IMPLEMENTED},
            {withAutoConfig, E_NOT_IMPLEMENTED},
            {withCpuCount, E_NOT_IMPLEMENTED},
            {withNodeType, E_NOT_IMPLEMENTED},
            {withNoCpusLeft, E_ARGUMENT}};

        for (const auto& [sysConfig, code]: sysConfigs) {
            TTempDir dir;
            auto sysConfigPath = dir.Path() / "nbs-sys.txt";
            TOFStream(sysConfigPath.GetPath()).Write(sysConfig);

            auto options = CreateOptions();
            options->SysConfig = sysConfigPath.GetPath();
            options->ActorSystemAvailableCpuCoresPercentage = 100;

            auto ci = TConfigInitializerYdb(std::move(options));
            ci.InitKikimrConfig();

            const auto& config = ci.KikimrConfig->GetActorSystemConfig();
            const TString before = config.ShortDebugString();

            const auto error =
                ci.ExcludeCpusFromActorSystem({2, 3, 18}, MakeCpus(32), 0);
            UNIT_ASSERT_VALUES_EQUAL_C(code, error.GetCode(), sysConfig);
            UNIT_ASSERT_VALUES_EQUAL_C(
                before,
                config.ShortDebugString(),
                sysConfig);
        }
    }

    Y_UNIT_TEST(ShouldNotExcludeCpusIfExecutorKeepsOnlyForeignCpus)
    {
        //
        // The daemon has no CPUs 24-31
        //

        const TString sysConfig = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "User"
                Affinity {
                    CpuList: "0-7,24-31"
                }
            }
            Executor {
                Type: BASIC
                Threads: 1
                Name: "IC"
            }
        )";

        TTempDir dir;
        auto sysConfigPath = dir.Path() / "nbs-sys.txt";
        TOFStream(sysConfigPath.GetPath()).Write(sysConfig);

        auto options = CreateOptions();
        options->SysConfig = sysConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitKikimrConfig();

        const auto& config = ci.KikimrConfig->GetActorSystemConfig();
        const TString before = config.ShortDebugString();

        const TVector<ui32> excludedCpus =
            {0, 1, 2, 3, 4, 5, 6, 7, 12, 13, 14, 15, 16, 17, 18, 19};

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ci.ExcludeCpusFromActorSystem(excludedCpus, MakeCpus(24), 0)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(before, config.ShortDebugString());

        //
        // The same config works on a host that has these CPUs
        //

        UNIT_ASSERT(!HasError(
            ci.ExcludeCpusFromActorSystem(excludedCpus, MakeCpus(32), 0)));
    }

    Y_UNIT_TEST(ShouldCountCpusLeftOnHostWithMoreThan256Cpus)
    {
        const TString sysConfig = R"(
            Executor {
                Type: BASIC
                Threads: 1
                Name: "System"
            }
        )";

        TTempDir dir;
        auto sysConfigPath = dir.Path() / "nbs-sys.txt";
        TOFStream(sysConfigPath.GetPath()).Write(sysConfig);

        auto options = CreateOptions();
        options->SysConfig = sysConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitKikimrConfig();

        const auto& config = ci.KikimrConfig->GetActorSystemConfig();
        const auto allowedCpus = MakeCpus(512);
        const auto excludedCpus = MakeCpus(16);

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ci.ExcludeCpusFromActorSystem(excludedCpus, allowedCpus, 497)
                .GetCode());
        UNIT_ASSERT(!config.GetExecutor(0).HasAffinity());

        UNIT_ASSERT(!HasError(
            ci.ExcludeCpusFromActorSystem(excludedCpus, allowedCpus, 496)));
        UNIT_ASSERT(config.GetExecutor(0).HasAffinity());
    }

    Y_UNIT_TEST(ShouldApplySystemTabletBackupPathRegardlessOfInitOrder)
    {
        for (const bool initKikimrFirst: {false, true}) {
            auto ci = TConfigInitializerYdb(CreateOptions());
            if (initKikimrFirst) {
                ci.InitKikimrConfig();
            }
            ci.ApplySystemTabletBackupPath("/var/backup/local");
            if (!initKikimrFirst) {
                ci.InitKikimrConfig();
            }

            UNIT_ASSERT_VALUES_EQUAL(
                "/var/backup/local",
                ci.KikimrConfig->GetSystemTabletBackupConfig()
                    .GetFilesystem()
                    .GetPath());
        }
    }

    Y_UNIT_TEST(ShouldTakeOtherSystemTabletBackupSettingsFromCms)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        ci.InitKikimrConfig();

        NKikimrConfig::TAppConfig cmsConfig;
        auto& cmsBackup = *cmsConfig.MutableSystemTabletBackupConfig();
        cmsBackup.MutableFilesystem()->SetPath("/var/backup/cms");
        cmsBackup.SetMaxBackupsLimit(7);
        cmsBackup.AddExcludeTabletIds(123);
        ci.ApplyCMSConfigs(cmsConfig);
        UNIT_ASSERT(!ci.KikimrConfig->HasSystemTabletBackupConfig());

        ci.ApplySystemTabletBackupPath("/var/backup/local");
        auto expected = cmsBackup;
        expected.MutableFilesystem()->SetPath("/var/backup/local");
        UNIT_ASSERT_VALUES_EQUAL(
            expected.SerializeAsString(),
            ci.KikimrConfig->GetSystemTabletBackupConfig().SerializeAsString());

        ci.ApplySystemTabletBackupPath("");
        UNIT_ASSERT(!ci.KikimrConfig->HasSystemTabletBackupConfig());
    }

    Y_UNIT_TEST(ShouldKeepSystemTabletBackupDisabledUntilEnabled)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        ci.InitKikimrConfig();
        ci.ApplySystemTabletBackupPath("/var/backup/local", false);
        UNIT_ASSERT(!ci.KikimrConfig->HasSystemTabletBackupConfig());

        NKikimrConfig::TAppConfig cmsConfig;
        cmsConfig.MutableSystemTabletBackupConfig()->SetMaxBackupsLimit(7);
        ci.ApplyCMSConfigs(std::move(cmsConfig));
        UNIT_ASSERT(!ci.KikimrConfig->HasSystemTabletBackupConfig());

        ci.ApplySystemTabletBackupPath("/var/backup/local", true);
        const auto& backupConfig =
            ci.KikimrConfig->GetSystemTabletBackupConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            "/var/backup/local",
            backupConfig.GetFilesystem().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(7, backupConfig.GetMaxBackupsLimit());
    }
}

}   // namespace NCloud::NStorage
