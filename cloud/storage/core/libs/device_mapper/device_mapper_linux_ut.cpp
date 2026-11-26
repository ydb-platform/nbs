#include "device_mapper_linux.h"

#include <library/cpp/testing/gtest/gtest.h>

#include <util/datetime/base.h>
#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/generic/guid.h>
#include <util/string/cast.h>
#include <util/system/file.h>

#include <linux/dm-ioctl.h>
#include <linux/fs.h>
#include <linux/loop.h>
#include <sys/ioctl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace NCloud::DM {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DEVICE_SIZE = 1024 * 1024;
constexpr ui32 BLOCK_SIZE = 4096;
constexpr auto REQUEST_TIMEOUT = TDuration::Seconds(10);

::testing::AssertionResult IsSuccess(
    const NThreading::TFuture<NProto::TError>& future)
{
    const auto& error = future.GetValue(REQUEST_TIMEOUT);
    if (HasError(error)) {
        return ::testing::AssertionFailure() << FormatError(error);
    }
    return ::testing::AssertionSuccess();
}

class TDeviceMapperTest: public ::testing::Test
{
protected:
    TTempDir Dir = TTempDir::NewTempDir("/tmp");
    const TFsPath MapperDir = Dir.Path() / "mapper";
    const TString MappedPath =
        (MapperDir / ("test-" + CreateGuidAsString())).GetPath();
    TFile Backing{(Dir.Path() / "backing").GetPath(), CreateAlways | RdWr};
    TFileHandle Loop;
    TString Path;
    IDeviceMapperPtr Mapper;

    void SetUp() override
    {
        MapperDir.MkDirs();
        const auto controlPath = (TFsPath("/dev/mapper") / "control").GetPath();
        const auto localControlPath = (MapperDir / "control").GetPath();
        ASSERT_EQ(0, symlink(controlPath.c_str(), localControlPath.c_str()))
            << strerror(errno);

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

        Mapper = CreateDeviceMapper(MapperDir.GetPath());
    }

    void TearDown() override
    {
        if (Mapper) {
            EXPECT_TRUE(IsSuccess(Mapper->Remove(Path, MappedPath)));
        }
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
        const TString expected(BLOCK_SIZE, 'x');
        device.Pwrite(expected.data(), expected.size(), offset);
        // Flush the mapped device before reading its backing file directly.
        device.Flush();
        TString actual(BLOCK_SIZE, '\0');
        Backing.Pload(actual.begin(), actual.size(), offset);
        ASSERT_EQ(expected, actual);
    }

    void CheckMappingExists(bool expected)
    {
        dm_ioctl status = {};
        status.version[0] = DM_VERSION_MAJOR;
        status.data_size = sizeof(status);
        const auto name = TFsPath(MappedPath).GetName();
        memcpy(status.name, name.c_str(), name.size());
        TFileHandle control(
            (MapperDir / "control").GetPath(),
            OpenExisting | RdWr);
        ASSERT_TRUE(control.IsOpen()) << strerror(errno);
        const int result = ioctl(control, DM_DEV_STATUS, &status);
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
    TString actual(BLOCK_SIZE, '\0');
    device.Pload(actual.begin(), actual.size(), 0);
    ASSERT_EQ(TString(BLOCK_SIZE, 'x'), actual);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
}

TEST_F(TDeviceMapperTest, ShouldResizeMappingToBackingDeviceCapacity)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));

    ASSERT_NO_FATAL_FAILURE(GrowBackingDevice());
    ASSERT_TRUE(IsSuccess(Mapper->Resize(Path, MappedPath, 2 * DEVICE_SIZE)));

    ASSERT_NO_FATAL_FAILURE(CheckSize(device, 2 * DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device, DEVICE_SIZE));
}

TEST_F(TDeviceMapperTest, ShouldKeepBusyMappingAndRemoveItAfterClose)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    {
        TFile device(MappedPath, OpenExisting | RdWr);
        const auto error =
            Mapper->Remove(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
        ASSERT_TRUE(HasError(error)) << "An open mapping was removed";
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

    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckSize(device, DEVICE_SIZE));
    ASSERT_NO_FATAL_FAILURE(CheckIO(device));
}

TEST_F(TDeviceMapperTest, ShouldReconcileBackingDeviceCapacityOnCreate)
{
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
    TFile device(MappedPath, OpenExisting | RdWr);
    ASSERT_NO_FATAL_FAILURE(CheckIO(device));
    ASSERT_NO_FATAL_FAILURE(GrowBackingDevice());

    auto restored = CreateDeviceMapper(MapperDir.GetPath());
    ASSERT_TRUE(IsSuccess(restored->Create(Path, MappedPath)));

    ASSERT_NO_FATAL_FAILURE(CheckSize(device, 2 * DEVICE_SIZE));
    TString actual(BLOCK_SIZE, '\0');
    device.Pload(actual.begin(), actual.size(), 0);
    ASSERT_EQ(TString(BLOCK_SIZE, 'x'), actual);
    ASSERT_NO_FATAL_FAILURE(CheckIO(device, DEVICE_SIZE));
}

TEST_F(TDeviceMapperTest, ShouldRollBackNewMappingOnNodeConflict)
{
    const TString expected = "keep this file";
    {
        TFile conflict(MappedPath, CreateAlways | RdWr);
        conflict.Write(expected.data(), expected.size());
    }

    const auto error =
        Mapper->Create(Path, MappedPath).GetValue(REQUEST_TIMEOUT);
    ASSERT_EQ(E_INVALID_STATE, error.GetCode()) << FormatError(error);
    ASSERT_NO_FATAL_FAILURE(CheckMappingExists(false));
    {
        TFile conflict(MappedPath, OpenExisting | RdOnly);
        TString actual(expected.size(), '\0');
        conflict.Load(actual.begin(), actual.size());
        ASSERT_EQ(expected, actual);
    }

    // Remove the deliberate conflict before checking normal creation/cleanup.
    ASSERT_EQ(0, unlink(MappedPath.c_str())) << strerror(errno);
    ASSERT_TRUE(IsSuccess(Mapper->Create(Path, MappedPath)));
}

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

}   // namespace NCloud::DM
