#include "device_mapper_linux.h"

#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>

#include <util/folder/path.h>
#include <util/string/builder.h>
#include <util/system/file.h>

#include <linux/dm-ioctl.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <optional>

namespace NCloud::DM {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 SECTOR_SIZE = 512;
constexpr size_t BUFFER_SIZE = 4096;

#define THROW_SERVICE_ERROR(code, stream)                                      \
    ythrow TServiceError(code) << stream

#define THROW_SYSTEM_ERROR(stream)                                             \
    do {                                                                       \
        const int systemError = LastSystemError();                             \
        char systemErrorText[1024] = {};                                       \
        LastSystemErrorText(                                                   \
            systemErrorText, sizeof(systemErrorText) - 1, systemError);        \
        THROW_SERVICE_ERROR(E_FAIL, stream << ": " << systemErrorText);        \
    } while (false)

struct TRequest
{
    alignas(dm_ioctl) std::array<char, BUFFER_SIZE> Data{};

    explicit TRequest(const TString& name, const TString& uuid = {})
    {
        auto& header = Header();
        if (name.size() >= sizeof(header.name) ||
            uuid.size() >= sizeof(header.uuid))
        {
            THROW_SERVICE_ERROR(
                E_ARGUMENT,
                "Device mapper name or UUID is too long");
        }
        // The oldest base version that we can use.
        header.version[0] = DM_VERSION_MAJOR;
        header.data_size = Data.size();
        header.data_start = sizeof(dm_ioctl);
        memcpy(header.name, name.c_str(), name.size());
        memcpy(header.uuid, uuid.c_str(), uuid.size());
    }

    dm_ioctl& Header()
    {
        return *reinterpret_cast<dm_ioctl*>(Data.data());
    }

    dm_target_spec& Target()
    {
        return *reinterpret_cast<dm_target_spec*>(
            Data.data() + Header().data_start);
    }

    void Submit(TFileHandle& control, unsigned long command)
    {
        if (ioctl(control, command, Data.data()) < 0) {
            THROW_SYSTEM_ERROR("Device mapper ioctl " << command);
        }
    }
};

struct TDeviceInfo
{
    TString Name;
    TString Path;
    TString Uuid;
    TString Parameters;
    ui64 Size = 0;
    bool ReadOnly = false;
};

TDeviceInfo MakeDeviceIdentity(
    const TString& path,
    const TString& mappedPath,
    const struct stat& st)
{
    if (!S_ISBLK(st.st_mode)) {
        THROW_SERVICE_ERROR(E_ARGUMENT, "Not a block device: " << path);
    }

    TDeviceInfo info;
    info.Path = mappedPath;
    info.Name = TFsPath(info.Path).GetName();
    info.Uuid = TStringBuilder()
                << "nbs-" << major(st.st_rdev) << "-" << minor(st.st_rdev);
    info.Parameters = TStringBuilder()
                      << major(st.st_rdev) << ":" << minor(st.st_rdev) << " 0";
    return info;
}

TDeviceInfo GetDeviceIdentity(const TString& path, const TString& mappedPath)
{
    struct stat st = {};
    if (stat(path.c_str(), &st) < 0) {
        THROW_SYSTEM_ERROR("Cannot stat " << path);
    }
    return MakeDeviceIdentity(path, mappedPath, st);
}

TDeviceInfo GetDeviceInfo(const TString& path, const TString& mappedPath)
{
    TFileHandle device(path, OpenExisting | RdOnly);
    if (!device.IsOpen()) {
        THROW_SYSTEM_ERROR("Cannot open " << path);
    }
    struct stat st = {};
    if (fstat(device, &st) < 0) {
        THROW_SYSTEM_ERROR("Cannot stat " << path);
    }
    auto info = MakeDeviceIdentity(path, mappedPath, st);

    if (ioctl(device, BLKGETSIZE64, &info.Size) < 0) {
        THROW_SYSTEM_ERROR("Cannot get size of " << path);
    }
    if (!info.Size || info.Size % SECTOR_SIZE) {
        THROW_SERVICE_ERROR(
            E_FAIL, "Invalid device size: " << info.Size);
    }
    int readOnly = 0;
    if (ioctl(device, BLKROGET, &readOnly) < 0) {
        THROW_SYSTEM_ERROR("Cannot get read-only state of " << path);
    }
    info.ReadOnly = readOnly != 0;
    return info;
}

// Returns nullopt if the mapping doesn't exist; validates existing mappings.
std::optional<dm_ioctl> GetStatus(TFileHandle& control, const TDeviceInfo& info)
{
    TRequest status(info.Name);
    if (ioctl(control, DM_DEV_STATUS, status.Data.data()) < 0) {
        if (errno == ENXIO) {
            return std::nullopt;
        }
        THROW_SYSTEM_ERROR("Cannot query mapping");
    }
    if (strncmp(
            status.Header().uuid,
            info.Uuid.c_str(), sizeof(status.Header().uuid)))
    {
        THROW_SERVICE_ERROR(
            E_INVALID_STATE,
            "Device mapper name is owned by another device: " << info.Name);
    }
    if (status.Header().flags & DM_DEFERRED_REMOVE) {
        THROW_SERVICE_ERROR(
            E_INVALID_STATE,
            "Mapping is pending removal: " << info.Name);
    }
    return status.Header();
}

void CreateNode(const TDeviceInfo& info, ui64 dev)
{
    if (mknod(info.Path.c_str(), S_IFBLK | 0600, dev) < 0 &&
        errno != EEXIST)
    {
        THROW_SYSTEM_ERROR("Cannot create " << info.Path);
    }
    struct stat st = {};
    if (stat(info.Path.c_str(), &st) < 0) {
        THROW_SYSTEM_ERROR("Cannot stat " << info.Path);
    }
    if (!S_ISBLK(st.st_mode) || st.st_rdev != dev) {
        THROW_SERVICE_ERROR(
            E_INVALID_STATE,
            "Device mapper node does not match mapping: " << info.Path);
    }
}

void RemoveNode(const TDeviceInfo& info, ui64 dev)
{
    struct stat st = {};
    if (stat(info.Path.c_str(), &st) < 0) {
        if (errno == ENOENT) {
            return;
        }
        THROW_SYSTEM_ERROR("Cannot stat " << info.Path);
    }
    if (!S_ISBLK(st.st_mode) || st.st_rdev != dev) {
        THROW_SERVICE_ERROR(
            E_INVALID_STATE,
            "Device mapper node does not match mapping: " << info.Path);
    }
    if (unlink(info.Path.c_str()) < 0 && errno != ENOENT) {
        THROW_SYSTEM_ERROR("Cannot remove " << info.Path);
    }
}

ui64 GetTableSize(TFileHandle& control, const TDeviceInfo& info)
{
    TRequest request({}, info.Uuid);
    request.Header().flags = DM_STATUS_TABLE_FLAG;
    request.Submit(control, DM_TABLE_STATUS);
    const auto& header = request.Header();
    if ((header.flags & DM_BUFFER_FULL_FLAG) || header.target_count != 1) {
        THROW_SERVICE_ERROR(
            E_INVALID_STATE,
            "Invalid linear mapping: " << info.Name);
    }
    const auto& target = request.Target();
    const auto* parameters = reinterpret_cast<const char*>(&target + 1);
    if (target.sector_start ||
        strncmp(target.target_type, "linear", DM_MAX_TYPE_NAME) ||
        TString(parameters) != info.Parameters)
    {
        THROW_SERVICE_ERROR(
            E_INVALID_STATE,
            "Mapping does not cover the expected backing device: "
                << info.Name);
    }
    return target.length * SECTOR_SIZE;
}

void ReconcileTable(TFileHandle& control, const TDeviceInfo& info, ui32 flags)
{
    const auto currentSize =
        flags & DM_ACTIVE_PRESENT_FLAG ? GetTableSize(control, info) : 0;
    if (!(flags & (DM_INACTIVE_PRESENT_FLAG | DM_SUSPEND_FLAG)) &&
        currentSize == info.Size)
    {
        return;
    }
    if (!info.Size || info.Size % SECTOR_SIZE) {
        THROW_SERVICE_ERROR(E_ARGUMENT, "Invalid mapping size: " << info.Size);
    }
    TRequest request({}, info.Uuid);
    if (info.ReadOnly) {
        request.Header().flags = DM_READONLY_FLAG;
    }
    auto& target = request.Target();
    target.length = info.Size / SECTOR_SIZE;
    memcpy(target.target_type, "linear", sizeof("linear"));
    if (sizeof(dm_ioctl) + sizeof(target) + info.Parameters.size() + 1 >
        request.Data.size())
    {
        THROW_SERVICE_ERROR(E_ARGUMENT, "Device mapper table is too large");
    }
    auto* parameters = reinterpret_cast<char*>(&target + 1);
    memcpy(parameters, info.Parameters.c_str(), info.Parameters.size() + 1);
    request.Header().target_count = 1;
    request.Submit(control, DM_TABLE_LOAD);

    // Activate the table without freezing the filesystem.
    TRequest resume({}, info.Uuid);
    resume.Header().flags = DM_SKIP_LOCKFS_FLAG;
    resume.Submit(control, DM_DEV_SUSPEND);
}

struct TMapping
{
    ui64 Device = 0;
    ui32 Flags = 0;
    bool Created = false;
};

TMapping GetMapping(TFileHandle& control, const TDeviceInfo& info)
{
    if (auto status = GetStatus(control, info)) {
        return {status->dev, status->flags, false};
    }

    TRequest create(info.Name, info.Uuid);
    create.Submit(control, DM_DEV_CREATE);
    return {create.Header().dev, create.Header().flags, true};
}

// Returns the removed mapping's device number, or nullopt if it doesn't exist.
std::optional<ui64> RemoveMapping(TFileHandle& control, const TDeviceInfo& info)
{
    const auto status = GetStatus(control, info);
    if (!status) {
        return std::nullopt;
    }

    // We don't use deferred removal, so busy mapping removal will fail.
    TRequest remove({}, info.Uuid);
    remove.Submit(control, DM_DEV_REMOVE);
    return status->dev;
}

////////////////////////////////////////////////////////////////////////////////

class TDeviceMapper final
    : public IDeviceMapper
    , public std::enable_shared_from_this<TDeviceMapper>
{
private:
    const ITaskQueuePtr Executor;
    const TString MapperDir;

public:
    explicit TDeviceMapper(TString mapperDir)
        : Executor(CreateLongRunningTaskExecutor("DeviceMapper"))
        , MapperDir(std::move(mapperDir))
    {
        Y_ENSURE(MapperDir, "Empty device mapper directory");
    }

    TFuture<NProto::TError> Create(
        const TString& path,
        const TString& mappedPath) override
    {
        return MakeFuture()
            .Apply([=, self = shared_from_this()](const auto&) {
                return self->Executor->Execute([=] {
                    self->DoCreate(path, mappedPath);
                    return NProto::TError();
                });
            })
            .Apply([](const auto& result) {
                return ExtractResponse(result);
            });
    }

    TFuture<NProto::TError> Remove(
        const TString& path,
        const TString& mappedPath) override
    {
        return MakeFuture()
            .Apply([=, self = shared_from_this()](const auto&) {
                return self->Executor->Execute([=] {
                    self->DoRemove(path, mappedPath);
                    return NProto::TError();
                });
            })
            .Apply([](const auto& result) {
                return ExtractResponse(result);
            });
    }

    TFuture<NProto::TError> Resize(
        const TString& path,
        const TString& mappedPath,
        ui64 bytes) override
    {
        return MakeFuture()
            .Apply([=, self = shared_from_this()](const auto&) {
                return self->Executor->Execute([=] {
                    self->DoResize(path, mappedPath, bytes);
                    return NProto::TError();
                });
            })
            .Apply([](const auto& result) {
                return ExtractResponse(result);
            });
    }

private:
    void DoCreate(const TString& path, const TString& mappedPath)
    {
        const auto info = GetDeviceInfo(path, mappedPath);
        const auto controlPath = (TFsPath(MapperDir) / "control").GetPath();
        TFileHandle control(controlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << controlPath);
        }
        const auto mapping = GetMapping(control, info);

        // Capture exceptions so rollback can report both errors.
        auto error = SafeExecute<NProto::TError>([&] {
            ReconcileTable(control, info, mapping.Flags);
            CreateNode(info, mapping.Device);
            return NProto::TError();
        });

        // Try to roll back on failure.
        if (HasError(error)) {
            if (mapping.Created) {
                auto cleanupError = SafeExecute<NProto::TError>([&] {
                    TRequest remove({}, info.Uuid);
                    remove.Submit(control, DM_DEV_REMOVE);
                    return NProto::TError();
                });
                if (HasError(cleanupError)) {
                    THROW_SERVICE_ERROR(
                        error.GetCode(),
                        error.GetMessage() << "; device mapper cleanup failed: "
                                           << FormatError(cleanupError));
                }
            }
            THROW_SERVICE_ERROR(error.GetCode(), error.GetMessage());
        }
    }

    void DoRemove(const TString& path, const TString& mappedPath)
    {
        const auto info = GetDeviceIdentity(path, mappedPath);
        const auto controlPath = (TFsPath(MapperDir) / "control").GetPath();
        TFileHandle control(controlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << controlPath);
        }
        if (const auto dev = RemoveMapping(control, info)) {
            RemoveNode(info, *dev);
        }
    }

    void DoResize(const TString& path,const TString& mappedPath, ui64 bytes)
    {
        const auto info = GetDeviceInfo(path, mappedPath);
        if (info.Size != bytes) {
            THROW_SERVICE_ERROR(
                E_ARGUMENT,
                "Backing device size does not match requested mapping size");
        }
        const auto controlPath = (TFsPath(MapperDir) / "control").GetPath();
        TFileHandle control(controlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << controlPath);
        }
        const auto status = GetStatus(control, info);
        if (!status) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Missing mapping: " << info.Name);
        }
        ReconcileTable(control, info, status->flags);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceMapperPtr CreateDeviceMapper(TString mapperDir)
{
    return std::make_shared<TDeviceMapper>(std::move(mapperDir));
}

}   // namespace NCloud::DM
