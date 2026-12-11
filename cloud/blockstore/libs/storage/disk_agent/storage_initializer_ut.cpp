#include "storage_initializer.h"

#include <cloud/blockstore/config/disk.pb.h>
#include <cloud/blockstore/config/storage.pb.h>
#include <cloud/blockstore/libs/nvme/nvme.h>
#include <cloud/blockstore/libs/service_local/storage_null.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>

#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/features/features_config.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/system/fs.h>

#include <algorithm>

namespace NCloud::NBlockStore::NStorage {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestNvmeManager
    : NNvme::INvmeManager
{
    THashMap<TString, TString> PathToSerial;
    THashMap<TString, TString> PathToModel;

    TTestNvmeManager(
            const TVector<std::pair<TString, TString>> pathToSerial,
            const TVector<std::pair<TString, TString>> pathToModel)
        : PathToSerial{pathToSerial.cbegin(), pathToSerial.cend()}
        , PathToModel{pathToModel.cbegin(), pathToModel.cend()}
    {}

    void Start() final
    {}

    void Stop() final
    {}

    TFuture<NProto::TError> Format(
        const TString& path,
        NNvme::nvme_secure_erase_setting ses) override
    {
        Y_UNUSED(path);
        Y_UNUSED(ses);

        return MakeFuture<NProto::TError>();
    }

    TFuture<NProto::TError> Deallocate(
        const TString& path,
        ui64 offsetBytes,
        ui64 sizeBytes) override
    {
        Y_UNUSED(path);
        Y_UNUSED(offsetBytes);
        Y_UNUSED(sizeBytes);

        return MakeFuture<NProto::TError>();
    }

    TResultOrError<TString> GetSerialNumber(const TString& path) override
    {
        auto it = PathToSerial.find(TFsPath{path}.Basename());
        if (it == PathToSerial.end()) {
            return MakeError(MAKE_SYSTEM_ERROR(42));
        }

        return it->second;
    }

    TResultOrError<TString> GetDeviceModel(const TString& path) override
    {
        auto it = PathToModel.find(TFsPath{path}.Basename());
        if (it == PathToModel.end()) {
            return MakeError(MAKE_SYSTEM_ERROR(EIO));
        }

        return it->second;
    }

    TResultOrError<bool> IsSsd(const TString& path) override
    {
        Y_UNUSED(path);

        return true;
    }

    NProto::TError StartSanitize(const TString& ctrlPath) override
    {
        Y_UNUSED(ctrlPath);

        return {};
    }

    TResultOrError<NNvme::TSanitizeStatus> GetSanitizeStatus(
        const TString& ctrlPath) override
    {
        Y_UNUSED(ctrlPath);

        return NNvme::TSanitizeStatus{};
    }

    NProto::TError ResetToSingleNamespace(const TString& ctrlPath) final
    {
        Y_UNUSED(ctrlPath);

        return {};
    }

    TResultOrError<NNvme::TLockdownState> GetLockdownState(
        const TString& ctrlPath) final
    {
        Y_UNUSED(ctrlPath);

        return NNvme::TLockdownState{};
    }

    NProto::TError EnsureLockdown(
        const TString& ctrlPath,
        const NNvme::TLockdownConfig& config) final
    {
        Y_UNUSED(ctrlPath, config);

        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture
    : NUnitTest::TBaseFixture
{
    const ui32 DeviceCountPerPath = 8;
    const ui32 PathCount = 4;
    const ui64 DeviceSize = 64_KB;
    const ui64 PaddingSize = 4_KB;
    const ui64 HeaderSize = 4_KB;
    const ui32 DefaultDeviceBlockSize = 4_KB;

    const TTempDir TempDir;
    const TFsPath DevicesPath = TempDir.Path() / "devices";
    const TFsPath CachedConfigPath = TempDir.Path() / "cache";

    NProto::TDiskAgentConfig DefaultConfig;

    const ILoggingServicePtr Logging = CreateLoggingService("console");

    TStorageConfigPtr StorageConfig;
    IStorageProviderPtr StorageProvider = NServer::CreateNullStorageProvider();

    void SetUpStorageDiscoveryConfig()
    {
        auto& discovery = *DefaultConfig.MutableStorageDiscoveryConfig();
        auto& path = *discovery.AddPathConfigs();
        path.SetPathRegExp(DevicesPath / "NVMENBS([0-9]{2})");
        auto& layout = *path.AddPoolConfigs()->MutableLayout();
        layout.SetDeviceSize(DeviceSize);
        layout.SetDevicePadding(PaddingSize);
        layout.SetHeaderSize(HeaderSize);
    }

    void SetUpStorage()
    {
        for (ui32 i = 0; i != PathCount; ++i) {
            PrepareFile("NVMENBS0" + ToString(i + 1));
        }
    }

    void PrepareFile(const TString& name)
    {
        TFile fileData(
            DevicesPath / name,
            EOpenModeFlag::CreateNew);
        fileData.Resize(
            HeaderSize + DeviceCountPerPath * DeviceSize +
            (DeviceCountPerPath - 1) * PaddingSize);
    }

    void SetUp(NUnitTest::TTestContext&) override
    {
        DevicesPath.MkDirs();
        CachedConfigPath.MkDirs();

        DefaultConfig.SetCachedConfigPath(CachedConfigPath / "config.txt");
        DefaultConfig.SetBackend(NProto::DISK_AGENT_BACKEND_AIO);
        DefaultConfig.SetAcquireRequired(true);
        DefaultConfig.SetDisableBrokenDevices(true);

        SetUpStorageDiscoveryConfig();
        SetUpStorage();

        StorageConfig = std::make_shared<TStorageConfig>(
            NProto::TStorageServiceConfig{},
            std::make_shared<NFeatures::TFeaturesConfig>());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TInitializerTest)
{
    Y_UNIT_TEST_F(ShouldInitialize, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        UNIT_ASSERT(!NFs::Exists(DefaultConfig.GetCachedConfigPath()));

        auto future = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel));

        const auto& r = future.GetValueSync();

        UNIT_ASSERT(NFs::Exists(DefaultConfig.GetCachedConfigPath()));

        UNIT_ASSERT_VALUES_EQUAL(
            PathCount * DeviceCountPerPath,
            r.Configs.size());

        UNIT_ASSERT_VALUES_EQUAL(r.Configs.size(), r.Devices.size());
        UNIT_ASSERT_VALUES_EQUAL(r.Configs.size(), r.Stats.size());
        UNIT_ASSERT_VALUES_EQUAL(0, r.Errors.size());
        UNIT_ASSERT_VALUES_EQUAL(0, r.ConfigMismatchErrors.size());
        UNIT_ASSERT_VALUES_EQUAL(0, r.DevicesWithSuspendedIO.size());

        auto configs = r.Configs;
        SortBy(configs, [](const auto& d) { return d.GetDeviceName(); });
        for (ui32 i = 0; i != PathCount; ++i) {
            const auto& sn = pathToSerial[i].second;
            for (ui32 j = 0; j != DeviceCountPerPath; ++j) {
                UNIT_ASSERT_VALUES_EQUAL(
                    sn,
                    configs[i * DeviceCountPerPath + j].GetSerialNumber());
            }
        }
    }

    Y_UNIT_TEST_F(ShouldInitializeHealthyDevicesAfterDiscoveryErrors, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };
        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };
        auto nvmeManager =
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel);
        auto agentConfig =
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000);

        auto initialFuture = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            agentConfig,
            StorageProvider,
            nvmeManager);
        const auto& initial = initialFuture.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(
            PathCount * DeviceCountPerPath, initial.Configs.size());
        UNIT_ASSERT_VALUES_EQUAL(0, initial.ConfigMismatchErrors.size());

        const TVector<TFsPath> brokenPaths{
            DevicesPath / "NVMENBS03",
            DevicesPath / "NVMENBS04"};
        for (const auto& brokenPath: brokenPaths) {
            brokenPath.DeleteIfExists();
            UNIT_ASSERT(NFs::SymLink(DevicesPath / "missing", brokenPath));
        }

        auto resultFuture = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            agentConfig,
            StorageProvider,
            nvmeManager);
        const auto& result = resultFuture.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(
            (PathCount - brokenPaths.size()) * DeviceCountPerPath,
            result.Configs.size());
        UNIT_ASSERT_VALUES_EQUAL(result.Configs.size(), result.Devices.size());
        UNIT_ASSERT_VALUES_EQUAL(result.Configs.size(), result.Stats.size());
        UNIT_ASSERT_VALUES_EQUAL(0, result.Errors.size());
        UNIT_ASSERT_VALUES_EQUAL(1, result.ConfigMismatchErrors.size());
        for (const auto& brokenPath: brokenPaths) {
            UNIT_ASSERT_C(
                result.ConfigMismatchErrors[0].Contains(brokenPath.GetPath()),
                result.ConfigMismatchErrors[0]);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            brokenPaths.size() * DeviceCountPerPath,
            result.LostDevicesIds.size());
        for (const auto& config: result.Configs) {
            for (const auto& brokenPath: brokenPaths) {
                UNIT_ASSERT_VALUES_UNEQUAL(brokenPath, config.GetDeviceName());
            }
            UNIT_ASSERT(config.GetState() == NProto::DEVICE_STATE_ONLINE);
        }
    }

    Y_UNIT_TEST_F(ShouldDetectChangeOfSerialNumber, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        auto future1 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel));

        const auto& r1 = future1.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(0, r1.DevicesWithSuspendedIO.size());

        const TVector<std::pair<TString, TString>> newPathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "new-X"},
            {"NVMENBS03", "Z"},
            {"NVMENBS04", "Y"},
            {"NVMENBS05", "A"},
        };

        const TVector<std::pair<TString, TString>> newPathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "new-B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
            {"NVMENBS05", "A"},
        };

        PrepareFile("NVMENBS05");

        auto future2 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(newPathToSerial, newPathToModel));

        const auto& r2 = future2.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(
            DeviceCountPerPath * (PathCount + 1),
            r2.Configs.size());

        UNIT_ASSERT_VALUES_EQUAL(0, r2.ConfigMismatchErrors.size());
        UNIT_ASSERT_VALUES_EQUAL(
            DeviceCountPerPath * 3,
            r2.DevicesWithSuspendedIO.size());

        {
            auto configs = r2.Configs;
            SortBy(configs, [](const auto& d) { return d.GetDeviceName(); });
            for (ui32 i = 0; i != PathCount; ++i) {
                const auto& sn = newPathToSerial[i].second;
                for (ui32 j = 0; j != DeviceCountPerPath; ++j) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        sn,
                        configs[i * DeviceCountPerPath + j].GetSerialNumber());
                }
            }
        }

        auto future3 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(newPathToSerial, newPathToModel));

        const auto& r3 = future3.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(0, r3.ConfigMismatchErrors.size());

        UNIT_ASSERT_VALUES_EQUAL(
            r2.DevicesWithSuspendedIO.size(),
            r3.DevicesWithSuspendedIO.size());

        UNIT_ASSERT_VALUES_EQUAL(r2.Configs.size(), r3.Configs.size());
        UNIT_ASSERT(std::equal(
            r2.Configs.cbegin(),
            r2.Configs.cend(),
            r3.Configs.cbegin(),
            r3.Configs.cend(),
            [](const auto& lhs, const auto& rhs)
            {
                return lhs.GetDeviceName() == rhs.GetDeviceName() &&
                       lhs.GetDeviceUUID() == rhs.GetDeviceUUID() &&
                       lhs.GetSerialNumber() == rhs.GetSerialNumber() &&
                       lhs.GetBlockSize() == rhs.GetBlockSize() &&
                       lhs.GetBlocksCount() == rhs.GetBlocksCount() &&
                       lhs.GetPhysicalOffset() == rhs.GetPhysicalOffset();
            }));
    }

    Y_UNIT_TEST_F(
        ShouldUpdateSerialNumberWhenRestoringConfigFromCache,
        TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        UNIT_ASSERT(!NFs::Exists(DefaultConfig.GetCachedConfigPath()));

        auto future1 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel));

        const auto& r1 = future1.GetValueSync();

        UNIT_ASSERT(NFs::Exists(DefaultConfig.GetCachedConfigPath()));

        const TVector<std::pair<TString, TString>> newPathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "A"},
            {"NVMENBS03", "Z"},
            {"NVMENBS04", "Y"},
        };

        const TVector<std::pair<TString, TString>> newPathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "BB"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        auto newConfig = DefaultConfig;
        newConfig.MutableStorageDiscoveryConfig()
            ->MutablePathConfigs(0)
            ->MutablePoolConfigs(0)
            ->MutableLayout()
            ->SetDevicePadding(PaddingSize * 2);

        auto future2 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(newConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(newPathToSerial, newPathToModel));

        const auto& r2 = future2.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(1, r2.ConfigMismatchErrors.size());
        UNIT_ASSERT_VALUES_EQUAL(
            DeviceCountPerPath * 3,
            r2.DevicesWithSuspendedIO.size());
        UNIT_ASSERT_VALUES_EQUAL(r1.Configs.size(), r2.Configs.size());
        UNIT_ASSERT(std::equal(
            r1.Configs.cbegin(),
            r1.Configs.cend(),
            r2.Configs.cbegin(),
            r2.Configs.cend(),
            [](const auto& lhs, const auto& rhs)
            {
                return lhs.GetDeviceName() == rhs.GetDeviceName() &&
                       lhs.GetDeviceUUID() == rhs.GetDeviceUUID() &&
                       lhs.GetBlockSize() == rhs.GetBlockSize() &&
                       lhs.GetBlocksCount() == rhs.GetBlocksCount() &&
                       lhs.GetPhysicalOffset() == rhs.GetPhysicalOffset();
            }));

        {
            auto configs = r2.Configs;
            SortBy(configs, [](const auto& d) { return d.GetDeviceName(); });
            for (ui32 i = 0; i != PathCount; ++i) {
                const auto& sn = newPathToSerial[i].second;
                for (ui32 j = 0; j != DeviceCountPerPath; ++j) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        sn,
                        configs[i * DeviceCountPerPath + j].GetSerialNumber());
                }
            }
        }
    }

    Y_UNIT_TEST_F(ShouldUpdateSerialNumberForMissingDevices, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        auto future1 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel));

        const auto& r1 = future1.GetValueSync();

        const TVector<std::pair<TString, TString>> newPathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "A"},
            {"NVMENBS03", "Z"},
            {"NVMENBS04", "Y"},
        };

        const TVector<std::pair<TString, TString>> newPathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "BB"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        auto newConfig = DefaultConfig;
        newConfig.MutableStorageDiscoveryConfig()
            ->MutablePathConfigs(0)
            ->SetPathRegExp(DevicesPath / "NVMENBS0([1])");

        auto future2 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(newConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(newPathToSerial, newPathToModel));

        const auto& r2 = future2.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(1, r2.ConfigMismatchErrors.size());
        UNIT_ASSERT_VALUES_EQUAL(
            DeviceCountPerPath * 3,
            r2.DevicesWithSuspendedIO.size());
        UNIT_ASSERT_VALUES_EQUAL(r1.Configs.size(), r2.Configs.size());
        UNIT_ASSERT(std::equal(
            r1.Configs.cbegin(),
            r1.Configs.cend(),
            r2.Configs.cbegin(),
            r2.Configs.cend(),
            [](const auto& lhs, const auto& rhs)
            {
                return lhs.GetDeviceName() == rhs.GetDeviceName() &&
                       lhs.GetDeviceUUID() == rhs.GetDeviceUUID() &&
                       lhs.GetBlockSize() == rhs.GetBlockSize() &&
                       lhs.GetBlocksCount() == rhs.GetBlocksCount() &&
                       lhs.GetPhysicalOffset() == rhs.GetPhysicalOffset();
            }));

        {
            auto configs = r2.Configs;
            SortBy(configs, [](const auto& d) { return d.GetDeviceName(); });
            for (ui32 i = 0; i != PathCount; ++i) {
                const auto& sn = newPathToSerial[i].second;
                for (ui32 j = 0; j != DeviceCountPerPath; ++j) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        sn,
                        configs[i * DeviceCountPerPath + j].GetSerialNumber());
                }
            }
        }
    }

    Y_UNIT_TEST_F(ShouldUpdateSerialNumberForStaticConfig, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        auto staticConfig = DefaultConfig;
        staticConfig.ClearStorageDiscoveryConfig();

        for (size_t i = 0; i != pathToSerial.size(); ++i) {
            const auto name = "NVMENBS0" + ToString(i + 1);
            auto& file = *staticConfig.AddFileDevices();
            file.SetFileSize(DeviceSize);
            file.SetBlockSize(DefaultDeviceBlockSize);
            file.SetPath(DevicesPath / name);
            file.SetDeviceId(name);
        }

        // set a custom serial number for the NVMENBS02
        staticConfig.MutableFileDevices(1)->SetSerialNumber("A");

        auto future = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(staticConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel));

        const auto& r = future.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(4, r.Configs.size());

        UNIT_ASSERT_VALUES_EQUAL("NVMENBS01", r.Configs[0].GetDeviceUUID());
        UNIT_ASSERT_VALUES_EQUAL("W", r.Configs[0].GetSerialNumber());

        UNIT_ASSERT_VALUES_EQUAL("NVMENBS02", r.Configs[1].GetDeviceUUID());
        UNIT_ASSERT_VALUES_EQUAL("A", r.Configs[1].GetSerialNumber());

        UNIT_ASSERT_VALUES_EQUAL("NVMENBS03", r.Configs[2].GetDeviceUUID());
        UNIT_ASSERT_VALUES_EQUAL("Y", r.Configs[2].GetSerialNumber());

        UNIT_ASSERT_VALUES_EQUAL("NVMENBS04", r.Configs[3].GetDeviceUUID());
        UNIT_ASSERT_VALUES_EQUAL("Z", r.Configs[3].GetSerialNumber());
    }

    Y_UNIT_TEST_F(ShouldInitializePaths, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        UNIT_ASSERT(!NFs::Exists(DefaultConfig.GetCachedConfigPath()));

        auto future = InitializePaths(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel),
            {DevicesPath / "NVMENBS01", DevicesPath / "NVMENBS03"});

        const auto& r = future.GetValueSync();

        UNIT_ASSERT(!NFs::Exists(DefaultConfig.GetCachedConfigPath()));

        UNIT_ASSERT_VALUES_EQUAL(
            2 * DeviceCountPerPath,
            r.Configs.size());

        UNIT_ASSERT_VALUES_EQUAL(r.Configs.size(), r.Devices.size());
        UNIT_ASSERT_VALUES_EQUAL(r.Configs.size(), r.Stats.size());
        UNIT_ASSERT_VALUES_EQUAL(0, r.Errors.size());
        UNIT_ASSERT_VALUES_EQUAL(0, r.ConfigMismatchErrors.size());
        UNIT_ASSERT_VALUES_EQUAL(0, r.DevicesWithSuspendedIO.size());

        THashSet<TString> allowedPaths{
            DevicesPath / "NVMENBS01",
            DevicesPath / "NVMENBS03"};
        for (const auto& config : r.Configs) {
            UNIT_ASSERT(allowedPaths.contains(config.GetDeviceName()));
        }
    }

    Y_UNIT_TEST_F(ShouldIgnoreNotAllowedPathsDuringConfigsCompare, TFixture)
    {
        const TVector<std::pair<TString, TString>> pathToSerial{
            {"NVMENBS01", "W"},
            {"NVMENBS02", "X"},
            {"NVMENBS03", "Y"},
            {"NVMENBS04", "Z"},
        };

        const TVector<std::pair<TString, TString>> pathToModel{
            {"NVMENBS01", "A"},
            {"NVMENBS02", "B"},
            {"NVMENBS03", "C"},
            {"NVMENBS04", "D"},
        };

        auto future1 = InitializeStorage(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(DefaultConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel));

        future1.GetValueSync();

        // Change config to allow only NVMENBS01, so there will be config
        // mismatch error on other paths.
        auto newConfig = DefaultConfig;
        newConfig.MutableStorageDiscoveryConfig()
            ->MutablePathConfigs(0)
            ->SetPathRegExp(DevicesPath / "NVMENBS([0-1]{2})");

        auto future2 = InitializePaths(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(newConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel),
            {DevicesPath / "NVMENBS01"});

        const auto& r2 = future2.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(0, r2.ConfigMismatchErrors.size());
        UNIT_ASSERT_VALUES_EQUAL(DeviceCountPerPath * 1, r2.Devices.size());
        for (const auto& deviceConfig: r2.Configs) {
            UNIT_ASSERT_VALUES_EQUAL(
                DevicesPath / "NVMENBS01",
                deviceConfig.GetDeviceName());
        }

        // The NVMENBS02 path is now allowed, so there must be a config mismatch
        // error.
        auto future3 = InitializePaths(
            Logging->CreateLog("Test"),
            StorageConfig,
            std::make_shared<TDiskAgentConfig>(newConfig, "rack", 1000),
            StorageProvider,
            std::make_shared<TTestNvmeManager>(pathToSerial, pathToModel),
            {DevicesPath / "NVMENBS02"});

        const auto& r3 = future3.GetValueSync();

        UNIT_ASSERT_VALUES_UNEQUAL(0, r3.ConfigMismatchErrors.size());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
