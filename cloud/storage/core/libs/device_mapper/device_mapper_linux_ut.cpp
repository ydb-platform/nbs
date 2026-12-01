#include "device_mapper_linux.h"

#include <library/cpp/testing/gtest/gtest.h>

#include <util/datetime/base.h>
#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/generic/guid.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/system/file.h>

#include <linux/dm-ioctl.h>
#include <linux/fs.h>
#include <linux/loop.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <cstring>

namespace NCloud::DM {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 SECTOR_SIZE = 512;
constexpr ui64 DEVICE_SIZE = 1024 * 1024;
constexpr ui32 IO_BUFFER_SIZE = 4096;
constexpr auto REQUEST_TIMEOUT = TDuration::Seconds(10);

enum class ETableState
{
    Suspended,
    Inactive,
    Empty,
};

::testing::AssertionResult IsSuccess(
    const NThreading::TFuture<NProto::TError>& future)
{
    const auto& error = future.GetValue(REQUEST_TIMEOUT);
    if (HasError(error)) {
        return ::testing::AssertionFailure() << FormatError(error);
    }
    return ::testing::AssertionSuccess();
}

struct TTableRequest
{
    dm_ioctl Header{};
    dm_target_spec Target{};
    char Parameters[128]{};
};

class TDeviceMapperTest: public ::testing::Test
{
protected:
    TTempDir Dir = TTempDir::NewTempDir("/tmp");
    const TFsPath MapperDir = Dir.Path() / "mapper";
    const TString MappedPath =
        (MapperDir / ("test-" + CreateGuidAsString())).GetPath();
    TFile Backing{(Dir.Path() / "backing").GetPath(), CreateAlways | RdWr};
    TFileHandle Control;
    TFileHandle Loop;
    ui64 BackingDevice = 0;
    TString Path;
    IDeviceMapperPtr Mapper;

    void SetUp() override
    {
        MapperDir.MkDirs();
        const auto controlPath = (TFsPath("/dev/mapper") / "control").GetPath();
        const auto localControlPath = (MapperDir / "control").GetPath();
        ASSERT_EQ(0, symlink(controlPath.c_str(), localControlPath.c_str()))
            << strerror(errno);
        Control = TFileHandle(localControlPath, OpenExisting | RdWr);
        ASSERT_TRUE(Control.IsOpen()) << strerror(errno);

        Backing.Resize(DEVICE_SIZE);
        TFileHandle control("/dev/loop-control", OpenExisting | RdWr);
        ASSERT_TRUE(control.IsOpen()) << strerror(errno);
        const int index = ioctl(control, LOOP_CTL_GET_FREE, 0);
        ASSERT_GE(index, 0) << strerror(errno);
        Path = "/dev/loop" + ToString(index);
        Loop = TFileHandle(Path, OpenExisting | RdWr);
        ASSERT_TRUE(Loop.IsOpen()) << strerror(errno);
        loop_config config = {};
        config.fd = Backing.GetHandle();
        config.info.lo_flags = LO_FLAGS_AUTOCLEAR;
        ASSERT_EQ(0, ioctl(Loop, LOOP_CONFIGURE, &config)) << strerror(errno);
        struct stat st = {};
        ASSERT_EQ(0, fstat(Loop, &st)) << strerror(errno);
        BackingDevice = st.st_rdev;

        Mapper = CreateDeviceMapper(MapperDir.GetPath());
    }

    void TearDown() override
    {
        if (!Control.IsOpen()) {
            return;
        }
        // These tests own the mapping under this unique name, even with an
        // unrelated UUID or an incomplete table. Cleanup must not depend on
        // the mapper's checks.
        auto status = MakeRequest();
        if (ioctl(Control, DM_DEV_STATUS, &status) < 0) {
            EXPECT_EQ(ENXIO, errno) << strerror(errno);
            return;
        }
        auto remove = MakeRequest();
        EXPECT_TRUE(Submit(DM_DEV_REMOVE, remove));
    }

    dm_ioctl MakeRequest() const
    {
        dm_ioctl request = {};
        request.version[0] = DM_VERSION_MAJOR;
        request.data_size = sizeof(request);
        request.data_start = sizeof(request);
        const auto name = TFsPath(MappedPath).GetName();
        memcpy(request.name, name.c_str(), name.size());
        return request;
    }

    ::testing::AssertionResult Submit(unsigned long command, dm_ioctl& request)
    {
        if (ioctl(Control, command, &request) < 0) {
            return ::testing::AssertionFailure()
                   << "Device mapper ioctl " << command << ": "
                   << strerror(errno);
        }
        return ::testing::AssertionSuccess();
    }

    TString ExpectedUuid() const
    {
        return TStringBuilder()
               << "nbs-" << major(BackingDevice) << "-" << minor(BackingDevice);
    }

    TString Parameters(ui64 offset = 0) const
    {
        return TStringBuilder() << major(BackingDevice) << ":"
                                << minor(BackingDevice) << " " << offset;
    }

    void CreateEmptyMapping(const TString& uuid)
    {
        auto request = MakeRequest();
        ASSERT_LT(uuid.size(), sizeof(request.uuid));
        memcpy(request.uuid, uuid.c_str(), uuid.size());
        ASSERT_TRUE(Submit(DM_DEV_CREATE, request));
        ASSERT_EQ(0, mknod(MappedPath.c_str(), S_IFBLK | 0600, request.dev))
            << strerror(errno);
    }

    void LoadTable(ui64 size, ui64 offset = 0, bool activate = false)
    {
        TTableRequest request;
        request.Header = MakeRequest();
        request.Header.data_size = sizeof(request);
        request.Header.data_start = offsetof(TTableRequest, Target);
        request.Header.target_count = 1;
        request.Target.length = size / SECTOR_SIZE;
        memcpy(request.Target.target_type, "linear", sizeof("linear"));
        const auto parameters = Parameters(offset);
        ASSERT_LT(parameters.size(), sizeof(request.Parameters));
        memcpy(request.Parameters, parameters.c_str(), parameters.size() + 1);
        ASSERT_TRUE(Submit(DM_TABLE_LOAD, request.Header));
        if (activate) {
            auto resume = MakeRequest();
            resume.flags = DM_SKIP_LOCKFS_FLAG;
            ASSERT_TRUE(Submit(DM_DEV_SUSPEND, resume));
        }
    }

    void CheckTable(ui64 size, ui64 offset = 0)
    {
        TTableRequest request;
        request.Header = MakeRequest();
        request.Header.data_size = sizeof(request);
        request.Header.data_start = offsetof(TTableRequest, Target);
        request.Header.flags = DM_STATUS_TABLE_FLAG;
        ASSERT_TRUE(Submit(DM_TABLE_STATUS, request.Header));
        ASSERT_FALSE(request.Header.flags & DM_BUFFER_FULL_FLAG);
        ASSERT_EQ(1u, request.Header.target_count);
        ASSERT_EQ(offsetof(TTableRequest, Target), request.Header.data_start);
        ASSERT_EQ(0u, request.Target.sector_start);
        ASSERT_EQ(size / SECTOR_SIZE, request.Target.length);
        ASSERT_STREQ("linear", request.Target.target_type);
        ASSERT_EQ(Parameters(offset), TString(request.Parameters));
    }

    void CheckMappingFlags(
        ui32 required = DM_ACTIVE_PRESENT_FLAG,
        ui32 forbidden = DM_SUSPEND_FLAG | DM_INACTIVE_PRESENT_FLAG |
                         DM_DEFERRED_REMOVE)
    {
        auto status = MakeRequest();
        ASSERT_TRUE(Submit(DM_DEV_STATUS, status));
        ASSERT_EQ(required, status.flags & required);
        ASSERT_EQ(0u, status.flags & forbidden);
    }

    void CheckMappingUnchanged(const dm_ioctl& expected)
    {
        auto status = MakeRequest();
        ASSERT_TRUE(Submit(DM_DEV_STATUS, status));
        ASSERT_EQ(expected.dev, status.dev);
        ASSERT_EQ(expected.flags, status.flags);
        ASSERT_EQ(expected.target_count, status.target_count);
        ASSERT_EQ(expected.event_nr, status.event_nr);
        ASSERT_STREQ(expected.uuid, status.uuid);
    }

    void CheckSize(const TFile& device, ui64 expected)
    {
        ui64 size = 0;
        ASSERT_EQ(0, ioctl(device.GetHandle(), BLKGETSIZE64, &size))
            << strerror(errno);
        ASSERT_EQ(expected, size);
    }

    void CheckIO(TFile& device, ui64 offset = 0)
    {
        ASSERT_NO_FATAL_FAILURE(CheckMappingFlags());
        const TString expected(IO_BUFFER_SIZE, 'x');
        device.Pwrite(expected.data(), expected.size(), offset);
        // Flush the mapped device before reading its backing file directly.
        device.Flush();
        TString actual(IO_BUFFER_SIZE, '\0');
        Backing.Pload(actual.begin(), actual.size(), offset);
        ASSERT_EQ(expected, actual);
    }

    void CheckData(const TFile& device, ui64 offset = 0)
    {
        ASSERT_NO_FATAL_FAILURE(CheckMappingFlags());
        // Read through the current table instead of reusing cached device
        // pages.
        ASSERT_EQ(0, ioctl(device.GetHandle(), BLKFLSBUF, 0))
            << strerror(errno);
        TString actual(IO_BUFFER_SIZE, '\0');
        device.Pload(actual.begin(), actual.size(), offset);
        ASSERT_EQ(TString(IO_BUFFER_SIZE, 'x'), actual);
    }

    void CheckMappingExists(bool expected)
    {
        auto status = MakeRequest();
        const int result = ioctl(Control, DM_DEV_STATUS, &status);
        if (expected) {
            ASSERT_EQ(0, result) << strerror(errno);
        } else {
            ASSERT_EQ(-1, result);
            ASSERT_EQ(ENXIO, errno) << strerror(errno);
        }
    }

    void GrowBackingDevice()
    {
        Backing.Resize(2 * DEVICE_SIZE);
        ASSERT_EQ(0, ioctl(Loop, LOOP_SET_CAPACITY, 0)) << strerror(errno);
    }
};

class TNodeConflictTest
    : public TDeviceMapperTest
    , public ::testing::WithParamInterface<bool>
{
};

class TTableRecoveryTest
    : public TDeviceMapperTest
    , public ::testing::WithParamInterface<ETableState>
{
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST_F(TDeviceMapperTest, ShouldCreateAndReuseMapping)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device));

    auto restored = CreateDeviceMapper(MapperDir.GetPath());
    ASSERT_TRUE(IsSuccess(restored->Create(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(CheckData(device));
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
}

TEST_F(TDeviceMapperTest, ShouldResizeMappingToBackingDeviceCapacity)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device));

    ASSERT_NO_FATAL_FAILURE(GrowBackingDevice());
    ASSERT_TRUE(IsSuccess(Mapper->Resize(Path, MappedPath, 2 * DEVICE_SIZE)));
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, 2 * DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckData(device));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device, DEVICE_SIZE));

    ASSERT_TRUE(IsSuccess(Mapper->Resize(Path, MappedPath, 2 * DEVICE_SIZE)));
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, 2 * DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckData(device));
    ASSERT_NO_FATAL_FAILURE(CheckData(device, DEVICE_SIZE));
}

TEST_F(TDeviceMapperTest, ShouldKeepBusyMappingAndRemoveItAfterClose)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    {
        TFile device(MappedPath, OpenExisting | RdWr);
        const auto error =
            Mapper->Remove(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
        ASSERT_EQ(E_FAIL, error.GetCode()) << FormatError(error);
        ASSERT_NO_FATAL_FAILURE(CheckMappingExists(true));
        ASSERT_TRUE(TFsPath(MappedPath).Exists());
        ASSERT_NO_FATAL_FAILURE(CheckIO(device));
    }

    ASSERT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
    ASSERT_FALSE(TFsPath(MappedPath).Exists());
}

TEST_F(TDeviceMapperTest, ShouldRecreateMissingNode)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    ASSERT_EQ(0, unlink(MappedPath.c_str())) << strerror(errno);
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(true));

    auto restored = CreateDeviceMapper(MapperDir.GetPath());
    ASSERT_TRUE(IsSuccess(restored->Create(Path, MappedPath)));
    {
        TFile device(MappedPath, OpenExisting | RdWr);
        ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
        ASSERT_NO_FATAL_FAILURE(CheckIO(device));
    }

    ASSERT_EQ(0, unlink(MappedPath.c_str())) << strerror(errno);
    ASSERT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
}

TEST_F(TDeviceMapperTest, ShouldUpdateMappingSizeOnCreate)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckIO(device));
    ASSERT_NO_FATAL_FAILURE(GrowBackingDevice());

    auto restored = CreateDeviceMapper(MapperDir.GetPath());
    ASSERT_TRUE(IsSuccess(restored->Create(Path, MappedPath)));

    ASSERT_NO_FATAL_FAILURE(CheckSize(device, 2 * DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckData(device));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device, DEVICE_SIZE));
}

TEST_P(TNodeConflictTest, ShouldPreserveConflictingFile)
{
    const bool existingMapping = GetParam();
    if (existingMapping) {
        ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
        ASSERT_EQ(0, unlink(MappedPath.c_str())) << strerror(errno);
    }
    const TString expected = "keep this file";
    {
        TFile conflict(MappedPath, CreateAlways | RdWr);
        conflict.Write(expected.data(), expected.size());
    }

    const auto error =
        Mapper->Create(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, error.GetCode()) << FormatError(error);
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(existingMapping));
    {
        TFile conflict(MappedPath, OpenExisting | RdOnly);
        TString actual(expected.size(), '\0');
        conflict.Load(actual.begin(), actual.size());
        ASSERT_EQ(expected, actual);
    }

    ASSERT_EQ(0, unlink(MappedPath.c_str())) << strerror(errno);
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
}

INSTANTIATE_TEST_SUITE_P(
    MappingState,
    TNodeConflictTest,
    ::testing::Bool(),
    [](const auto& info)
    { return info.param ? "ExistingMapping" : "NewMapping"; });

TEST_F(TDeviceMapperTest, ShouldRejectResizeCapacityMismatch)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    const auto error = Mapper->Resize(Path, MappedPath, 2 * DEVICE_SIZE)
                           .GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);

    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device));
}

TEST_F(TDeviceMapperTest, ShouldRejectResizeWithoutMapping)
{
    const auto error =
        Mapper->Resize(Path, MappedPath, DEVICE_SIZE).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, error.GetCode()) << FormatError(error);
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
    ASSERT_FALSE(TFsPath(MappedPath).Exists());
}

TEST_F(TDeviceMapperTest, ShouldRemoveMappingIdempotently)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    ASSERT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));
    ASSERT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
    ASSERT_FALSE(TFsPath(MappedPath).Exists());
}

TEST_F(TDeviceMapperTest, ShouldPreserveUnrelatedNodeOnRemoval)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    ASSERT_EQ(0, unlink(MappedPath.c_str())) << strerror(errno);
    ASSERT_EQ(0, mknod(MappedPath.c_str(), S_IFBLK | 0600, BackingDevice))
        << strerror(errno);
    struct stat before = {};
    ASSERT_EQ(0, lstat(MappedPath.c_str(), &before)) << strerror(errno);

    const auto error =
        Mapper->Remove(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, error.GetCode()) << FormatError(error);
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
    // Removal must also preserve this node when the mapping is absent.
    ASSERT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));

    struct stat after = {};
    ASSERT_EQ(0, lstat(MappedPath.c_str(), &after)) << strerror(errno);
    ASSERT_EQ(before.st_dev, after.st_dev);
    ASSERT_EQ(before.st_ino, after.st_ino);
    ASSERT_EQ(before.st_mode, after.st_mode);
    ASSERT_EQ(before.st_rdev, after.st_rdev);
}

TEST_F(TDeviceMapperTest, ShouldRemoveMappingWithZeroBackingCapacity)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    Backing.Resize(0);
    ASSERT_EQ(0, ioctl(Loop, LOOP_SET_CAPACITY, 0)) << strerror(errno);
    ui64 size = DEVICE_SIZE;
    ASSERT_EQ(0, ioctl(Loop, BLKGETSIZE64, &size)) << strerror(errno);
    ASSERT_EQ(0u, size);

    ASSERT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
    ASSERT_FALSE(TFsPath(MappedPath).Exists());
}

TEST_P(TTableRecoveryTest, ShouldRecoverTableWithoutCapacityChange)
{
    if (GetParam() == ETableState::Empty) {
        ASSERT_NO_FATAL_FAILURE(CreateEmptyMapping(ExpectedUuid()));
        ASSERT_NO_FATAL_FAILURE(CheckMappingFlags(0, DM_ACTIVE_PRESENT_FLAG));
    } else {
        ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
        {
            TFile device(MappedPath, OpenExisting | RdWr);
            ASSERT_NO_FATAL_FAILURE(CheckIO(device));
        }
        if (GetParam() == ETableState::Suspended) {
            auto suspend = MakeRequest();
            suspend.flags = DM_SUSPEND_FLAG | DM_SKIP_LOCKFS_FLAG;
            ASSERT_TRUE(Submit(DM_DEV_SUSPEND, suspend));
            ASSERT_NO_FATAL_FAILURE(CheckMappingFlags(
                DM_ACTIVE_PRESENT_FLAG | DM_SUSPEND_FLAG,
                DM_INACTIVE_PRESENT_FLAG));
        } else {
            // A pending table with a different size must be replaced, not
            // blindly activated just because the active table has the right
            // size.
            ASSERT_NO_FATAL_FAILURE(LoadTable(DEVICE_SIZE / 2));
            ASSERT_NO_FATAL_FAILURE(CheckMappingFlags(
                DM_ACTIVE_PRESENT_FLAG | DM_INACTIVE_PRESENT_FLAG,
                DM_SUSPEND_FLAG));
        }
    }

    ASSERT_TRUE(IsSuccess(Mapper->Resize(Path, MappedPath, DEVICE_SIZE)));
    ASSERT_NO_FATAL_FAILURE(CheckMappingFlags());
    ASSERT_NO_FATAL_FAILURE(CheckTable(DEVICE_SIZE));
    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
    if (GetParam() != ETableState::Empty) {
        ASSERT_NO_FATAL_FAILURE(CheckData(device));
    }
    ASSERT_NO_FATAL_FAILURE(CheckIO(device, DEVICE_SIZE - IO_BUFFER_SIZE));
}

INSTANTIATE_TEST_SUITE_P(
    TableState,
    TTableRecoveryTest,
    ::testing::Values(
        ETableState::Suspended,
        ETableState::Inactive,
        ETableState::Empty),
    [](const auto& info)
    {
        switch (info.param) {
            case ETableState::Suspended:
                return "Suspended";
            case ETableState::Inactive:
                return "Inactive";
            case ETableState::Empty:
                return "Empty";
        }
        return "Unknown";
    });

TEST_F(TDeviceMapperTest, ShouldRejectUnrelatedMapping)
{
    // Use our UUID namespace with a different backing-device identity.
    const TString unrelatedUuid = TStringBuilder()
                                  << "nbs-" << major(BackingDevice) << "-"
                                  << (minor(BackingDevice) ^ 1u);
    ASSERT_NE(ExpectedUuid(), unrelatedUuid);
    ASSERT_NO_FATAL_FAILURE(CreateEmptyMapping(unrelatedUuid));
    auto before = MakeRequest();
    ASSERT_TRUE(Submit(DM_DEV_STATUS, before));
    const auto createError =
        Mapper->Create(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, createError.GetCode())
        << FormatError(createError);
    ASSERT_NO_FATAL_FAILURE(CheckMappingUnchanged(before));
    ASSERT_TRUE(TFsPath(MappedPath).Exists());

    const auto resizeError =
        Mapper->Resize(Path, MappedPath, DEVICE_SIZE).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, resizeError.GetCode())
        << FormatError(resizeError);
    ASSERT_NO_FATAL_FAILURE(CheckMappingUnchanged(before));
    ASSERT_TRUE(TFsPath(MappedPath).Exists());

    const auto removeError =
        Mapper->Remove(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, removeError.GetCode())
        << FormatError(removeError);
    ASSERT_NO_FATAL_FAILURE(CheckMappingUnchanged(before));
    ASSERT_TRUE(TFsPath(MappedPath).Exists());
}

TEST_F(TDeviceMapperTest, ShouldRejectUnexpectedActiveTable)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(LoadTable(DEVICE_SIZE - SECTOR_SIZE, 1, true));
    auto before = MakeRequest();
    ASSERT_TRUE(Submit(DM_DEV_STATUS, before));
    const auto createError =
        Mapper->Create(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, createError.GetCode())
        << FormatError(createError);
    ASSERT_NO_FATAL_FAILURE(CheckMappingUnchanged(before));
    ASSERT_NO_FATAL_FAILURE(CheckTable(DEVICE_SIZE - SECTOR_SIZE, 1));

    const auto resizeError =
        Mapper->Resize(Path, MappedPath, DEVICE_SIZE).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, resizeError.GetCode())
        << FormatError(resizeError);
    ASSERT_NO_FATAL_FAILURE(CheckMappingUnchanged(before));
    ASSERT_NO_FATAL_FAILURE(CheckTable(DEVICE_SIZE - SECTOR_SIZE, 1));
}

TEST_F(TDeviceMapperTest, ShouldPreserveReadOnlyState)
{
    const TString expected(IO_BUFFER_SIZE, 'x');
    Backing.Pwrite(expected.data(), expected.size(), 0);
    Backing.Flush();
    int readOnly = 1;
    ASSERT_EQ(0, ioctl(Loop, BLKROSET, &readOnly)) << strerror(errno);
    Y_DEFER
    {
        int readWrite = 0;
        EXPECT_EQ(0, ioctl(Loop, BLKROSET, &readWrite)) << strerror(errno);
    };

    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(
        CheckMappingFlags(DM_ACTIVE_PRESENT_FLAG | DM_READONLY_FLAG));
    TFile device(MappedPath, OpenExisting | RdOnly);
    ASSERT_NO_FATAL_FAILURE(CheckData(device));

    auto restored = CreateDeviceMapper(MapperDir.GetPath());
    ASSERT_TRUE(IsSuccess(restored->Create(Path, MappedPath)));
    ASSERT_NO_FATAL_FAILURE(
        CheckMappingFlags(DM_ACTIVE_PRESENT_FLAG | DM_READONLY_FLAG));
    ASSERT_NO_FATAL_FAILURE(GrowBackingDevice());
    ASSERT_TRUE(IsSuccess(Mapper->Resize(Path, MappedPath, 2 * DEVICE_SIZE)));
    ASSERT_NO_FATAL_FAILURE(
        CheckMappingFlags(DM_ACTIVE_PRESENT_FLAG | DM_READONLY_FLAG));
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, 2 * DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckData(device));
}

}   // namespace NCloud::DM
