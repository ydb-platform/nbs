#include "device_mapper_linux.h"

#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/folder/path.h>
#include <util/generic/strbuf.h>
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
#include <utility>

namespace NCloud::NDeviceMapper {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 SECTOR_SIZE = 512;
constexpr size_t BUFFER_SIZE = 4096;

#define THROW_SERVICE_ERROR(code, stream)                                      \
    do {                                                                       \
        const auto errorCode = (code);                                         \
        const TString errorMessage = TStringBuilder() << stream;               \
        STORAGE_ERROR(errorMessage);                                           \
        ythrow TServiceError(errorCode) << errorMessage;                       \
    } while (false)

#define THROW_SYSTEM_ERROR(stream)                                             \
    do {                                                                       \
        const int systemError = LastSystemError();                             \
        char systemErrorText[1024] = {};                                       \
        LastSystemErrorText(                                                   \
            systemErrorText,                                                   \
            sizeof(systemErrorText) - 1,                                       \
            systemError);                                                      \
        THROW_SERVICE_ERROR(                                                   \
            MAKE_SYSTEM_ERROR(systemError),                                    \
            stream << ": " << systemErrorText);                                \
    } while (false)

struct TRequest
{
    alignas(dm_ioctl) std::array<char, BUFFER_SIZE> Data{};

    dm_ioctl& Header()
    {
        return *reinterpret_cast<dm_ioctl*>(Data.data());
    }

    dm_target_spec& Target()
    {
        return *reinterpret_cast<dm_target_spec*>(
            Data.data() + Header().data_start);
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

struct TMapping
{
    ui64 Device = 0;
    ui32 Flags = 0;
    bool Created = false;
};

////////////////////////////////////////////////////////////////////////////////

class TDeviceMapper final
    : public IDeviceMapper
    , public std::enable_shared_from_this<TDeviceMapper>
{
private:
    const ITaskQueuePtr Executor;
    const TString ControlPath;
    TLog Log;

public:
    TDeviceMapper(TLog log, TString controlPath)
        : Executor(CreateLongRunningTaskExecutor("DeviceMapper"))
        , ControlPath(std::move(controlPath))
        , Log(std::move(log))
    {
        Y_ENSURE(ControlPath, "Empty device mapper control path");
    }

    TFuture<NProto::TError> Create(
        const TString& path,
        const TString& mappedPath) override
    {
        return Execute([=, self = shared_from_this()] {
            self->DoCreate(path, mappedPath);
        });
    }

    TFuture<NProto::TError> Remove(const TString& mappedPath) override
    {
        return Execute([=, self = shared_from_this()] {
            self->DoRemove(mappedPath);
        });
    }

    TFuture<NProto::TError> Suspend(
        const TString& path,
        const TString& mappedPath) override
    {
        return Execute([=, self = shared_from_this()] {
            self->DoSuspend(path, mappedPath);
        });
    }

    TFuture<NProto::TError> Resume(
        const TString& path,
        const TString& mappedPath) override
    {
        return Execute([=, self = shared_from_this()] {
            self->DoResume(path, mappedPath);
        });
    }

    TFuture<NProto::TError> Resize(
        const TString& path,
        const TString& mappedPath,
        ui64 bytes) override
    {
        return Execute([=, self = shared_from_this()] {
            self->DoResize(path, mappedPath, bytes);
        });
    }

private:
    template <typename F>
    TFuture<NProto::TError> Execute(F func)
    {
        return SafeAsyncExecute([&] {
            return Executor->Execute([func = std::move(func)] {
                return SafeExecute<NProto::TError>([&] {
                    func();
                    return NProto::TError();
                });
            });
        });
    }

    TRequest MakeRequest(const TString& name, const TString& uuid = {})
    {
        TRequest request;
        auto& header = request.Header();
        if (name.size() >= sizeof(header.name) ||
            uuid.size() >= sizeof(header.uuid))
        {
            THROW_SERVICE_ERROR(
                E_ARGUMENT,
                "Device mapper name or UUID is too long");
        }
        // The oldest base version that we can use.
        header.version[0] = DM_VERSION_MAJOR;
        header.data_size = request.Data.size();
        header.data_start = sizeof(dm_ioctl);
        memcpy(header.name, name.c_str(), name.size());
        memcpy(header.uuid, uuid.c_str(), uuid.size());
        return request;
    }

    void Submit(TFileHandle& control, TRequest& request, unsigned long command)
    {
        const auto& header = request.Header();
        const TStringBuf id = header.uuid[0] ? header.uuid : header.name;
        if (ioctl(control, command, request.Data.data()) < 0) {
            THROW_SYSTEM_ERROR(
                "Device mapper ioctl " << command << " failed for " << id);
        }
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
        if (!S_ISBLK(st.st_mode)) {
            THROW_SERVICE_ERROR(E_ARGUMENT, "Not a block device: " << path);
        }

        TDeviceInfo info;
        info.Path = mappedPath;
        info.Name = TFsPath(info.Path).GetName();
        info.Uuid = TStringBuilder()
                    << "nbs-" << major(st.st_rdev) << "-" << minor(st.st_rdev);
        info.Parameters = TStringBuilder() << major(st.st_rdev) << ":"
                                           << minor(st.st_rdev) << " 0";

        if (ioctl(device, BLKGETSIZE64, &info.Size) < 0) {
            THROW_SYSTEM_ERROR("Cannot get size of " << path);
        }
        if (info.Size == 0) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Device " << path << " has zero size");
        }
        int readOnly = 0;
        if (ioctl(device, BLKROGET, &readOnly) < 0) {
            THROW_SYSTEM_ERROR("Cannot get read-only state of " << path);
        }
        info.ReadOnly = readOnly != 0;
        return info;
    }

    // Returns nullopt if the mapping is missing; otherwise checks UUID and
    // removal state.
    std::optional<dm_ioctl> GetStatus(
        TFileHandle& control,
        const TDeviceInfo& info)
    {
        auto status = MakeRequest(info.Name);
        if (ioctl(control, DM_DEV_STATUS, status.Data.data()) < 0) {
            if (errno == ENXIO) {
                return std::nullopt;
            }
            THROW_SYSTEM_ERROR("Cannot query mapping " << info.Name);
        }
        if (strncmp(
                status.Header().uuid,
                info.Uuid.c_str(), sizeof(status.Header().uuid)))
        {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "UUID mismatch for " << info.Name << ": expected " << info.Uuid
                                     << ", actual " << status.Header().uuid);
        }
        if (status.Header().flags & DM_DEFERRED_REMOVE) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Mapping " << info.Name << " is pending removal");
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
        if (!S_ISBLK(st.st_mode)) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Not a block device: " << info.Path);
        }
        if (st.st_rdev != dev) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Device mismatch for " << info.Path << ": expected "
                    << major(dev) << ":" << minor(dev) << ", actual "
                    << major(st.st_rdev) << ":" << minor(st.st_rdev));
        }
    }

    ui64 GetTableSize(TFileHandle& control, const TDeviceInfo& info)
    {
        auto request = MakeRequest({}, info.Uuid);
        request.Header().flags = DM_STATUS_TABLE_FLAG;
        Submit(control, request, DM_TABLE_STATUS);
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
                "Mapping " << info.Name
                           << " does not cover the expected backing device");
        }
        return target.length * SECTOR_SIZE;
    }

    void SetSuspended(
        TFileHandle& control,
        const TDeviceInfo& info,
        bool suspended)
    {
        auto request = MakeRequest({}, info.Uuid);
        request.Header().flags = DM_SKIP_LOCKFS_FLAG;
        if (suspended) {
            request.Header().flags |= DM_SUSPEND_FLAG;
        }
        Submit(control, request, DM_DEV_SUSPEND);
    }

    void ReconcileTable(
        TFileHandle& control,
        const TDeviceInfo& info,
        ui32 flags,
        bool resume)
    {
        const auto currentSize =
            flags & DM_ACTIVE_PRESENT_FLAG ? GetTableSize(control, info) : 0;
        if (!(flags & (DM_INACTIVE_PRESENT_FLAG | DM_SUSPEND_FLAG)) &&
            currentSize == info.Size)
        {
            return;
        }
        STORAGE_INFO(
            "Reload mapping "
            << info.Name << ": current_size=" << currentSize
            << " requested_size=" << info.Size
            << " is_suspended=" << (bool)(flags & DM_SUSPEND_FLAG)
            << " has_inactive_table="
            << (bool)(flags & DM_INACTIVE_PRESENT_FLAG));
        auto request = MakeRequest({}, info.Uuid);
        if (info.ReadOnly) {
            request.Header().flags = DM_READONLY_FLAG;
        }
        auto& target = request.Target();
        target.length = info.Size / SECTOR_SIZE;
        memcpy(target.target_type, "linear", sizeof("linear"));
        if (sizeof(dm_ioctl) + sizeof(target) + info.Parameters.size() + 1 >
            request.Data.size())
        {
            THROW_SERVICE_ERROR(
                E_ARGUMENT,
                "Table for " << info.Name << " is too large");
        }
        auto* parameters = reinterpret_cast<char*>(&target + 1);
        memcpy(parameters, info.Parameters.c_str(), info.Parameters.size() + 1);
        request.Header().target_count = 1;
        Submit(control, request, DM_TABLE_LOAD);

        if (resume) {
            SetSuspended(control, info, false);
        }
    }

    TMapping GetMapping(TFileHandle& control, const TDeviceInfo& info)
    {
        if (auto status = GetStatus(control, info)) {
            STORAGE_INFO(
                "Reused mapping " << info.Name << ": uuid=" << info.Uuid);
            return {status->dev, status->flags, false};
        }

        auto create = MakeRequest(info.Name, info.Uuid);
        Submit(control, create, DM_DEV_CREATE);
        STORAGE_INFO(
            "Allocated mapping " << info.Name << ": uuid=" << info.Uuid);
        return {create.Header().dev, create.Header().flags, true};
    }

    void DoCreate(const TString& path, const TString& mappedPath)
    {
        STORAGE_INFO(
            "Create mapping: path=" << path << " mapped_path=" << mappedPath);
        const auto info = GetDeviceInfo(path, mappedPath);
        TFileHandle control(ControlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << ControlPath);
        }
        const auto mapping = GetMapping(control, info);

        // Capture exceptions so we can clean up if necessary.
        auto error = SafeExecute<NProto::TError>([&] {
            ReconcileTable(control, info, mapping.Flags, true);
            CreateNode(info, mapping.Device);
            return NProto::TError();
        });

        // Remove freshly allocated mappings on failure.
        if (HasError(error)) {
            if (mapping.Created) {
                auto cleanupError = SafeExecute<NProto::TError>([&] {
                    auto remove = MakeRequest({}, info.Uuid);
                    Submit(control, remove, DM_DEV_REMOVE);
                    return NProto::TError();
                });
                if (HasError(cleanupError)) {
                    THROW_SERVICE_ERROR(
                        error.GetCode(),
                        error.GetMessage()
                            << "; rollback failed for " << info.Name << ": "
                            << FormatError(cleanupError));
                }
            }
            // Raise the error without logging it again.
            throw TServiceError(error.GetCode()) << error.GetMessage();
        }
    }

    void DoRemove(const TString& mappedPath)
    {
        STORAGE_INFO("Remove mapping " << mappedPath);
        TFileHandle control(ControlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << ControlPath);
        }
        // We don't use deferred removal, so removing a busy mapping will fail.
        auto remove = MakeRequest(TFsPath(mappedPath).GetName());
        if (ioctl(control, DM_DEV_REMOVE, remove.Data.data()) < 0) {
            if (errno != ENXIO) {
                THROW_SYSTEM_ERROR("Cannot remove the mapping " << mappedPath);
            }
            STORAGE_WARN("Mapping " << mappedPath << " is missing");
        }
        if (unlink(mappedPath.c_str()) < 0 && errno != ENOENT) {
            THROW_SYSTEM_ERROR("Cannot remove " << mappedPath);
        }
    }

    std::pair<TFileHandle, TDeviceInfo> OpenMapping(
        const TString& path,
        const TString& mappedPath)
    {
        auto info = GetDeviceInfo(path, mappedPath);
        TFileHandle control(ControlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << ControlPath);
        }
        const auto status = GetStatus(control, info);
        if (!status || !(status->flags & DM_ACTIVE_PRESENT_FLAG)) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Mapping " << info.Name << " has no active table");
        }
        GetTableSize(control, info);
        return {std::move(control), std::move(info)};
    }

    void DoSuspend(const TString& path, const TString& mappedPath)
    {
        STORAGE_INFO("Suspend mapping " << mappedPath);
        auto [control, info] = OpenMapping(path, mappedPath);
        SetSuspended(control, info, true);
    }

    void DoResume(const TString& path, const TString& mappedPath)
    {
        STORAGE_INFO("Resume mapping " << mappedPath);
        auto [control, info] = OpenMapping(path, mappedPath);
        SetSuspended(control, info, false);
    }

    void DoResize(const TString& path, const TString& mappedPath, ui64 bytes)
    {
        STORAGE_INFO(
            "Resize mapping " << mappedPath << " to " << bytes << " bytes");
        const auto info = GetDeviceInfo(path, mappedPath);
        if (info.Size != bytes) {
            THROW_SERVICE_ERROR(
                E_ARGUMENT,
                "Size mismatch for " << mappedPath << ": backing device " << path
                    << " is " << info.Size << " bytes, requested " << bytes << " bytes");
        }
        TFileHandle control(ControlPath, OpenExisting | RdWr);
        if (!control.IsOpen()) {
            THROW_SYSTEM_ERROR("Cannot open " << ControlPath);
        }
        const auto status = GetStatus(control, info);
        if (!status) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Mapping " << info.Name << " is missing");
        }
        if (!(status->flags & DM_SUSPEND_FLAG)) {
            THROW_SERVICE_ERROR(
                E_INVALID_STATE,
                "Mapping " << info.Name << " is not suspended");
        }
        ReconcileTable(control, info, status->flags, false);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceMapperPtr CreateDeviceMapper(TLog log, TString controlPath)
{
    return std::make_shared<TDeviceMapper>(std::move(log), std::move(controlPath));
}

}   // namespace NCloud::NDeviceMapper
