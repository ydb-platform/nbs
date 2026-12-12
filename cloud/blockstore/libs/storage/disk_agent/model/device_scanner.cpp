#include "device_scanner.h"

#include <util/string/builder.h>
#include <util/system/file.h>

#include <sys/stat.h>

#include <filesystem>
#include <regex>

namespace NCloud::NBlockStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

ui32 GetBlockSize(const std::string& path)
{
    struct stat s{};

    if (::stat(path.c_str(), &s)) {
        const int ec = errno;
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(ec))
            << "can't get information about a file " << path << ": "
            << ::strerror(ec);
    }

    if (!s.st_blksize) {
        STORAGE_THROW_SERVICE_ERROR(E_FAIL) << "zero block size: " << path;
    }

    return s.st_blksize;
}

ui64 GetFileLength(const std::string& path)
{
    TFileHandle file(
        path.c_str(),
        EOpenModeFlag::RdOnly | EOpenModeFlag::OpenExisting);

    if (!file.IsOpen()) {
        const int ec = errno;
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(ec))
            << "unable to open file " << path << " error: " << ::strerror(ec);
    }

    const i64 size = file.Seek(0, sEnd);

    if (size == -1) {
        const int ec = errno;
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(ec))
            << "unable to retrive file size " << path;
    }

    if (!size) {
        STORAGE_THROW_SERVICE_ERROR(E_FAIL) << "zero file size: " << path;
    }

    return size;
}

NProto::TError ScanDevice(
    const std::filesystem::directory_entry& entry,
    const std::regex& re,
    const NProto::TStorageDiscoveryConfig::TPathConfig& pathConfig,
    const TDeviceCallback& callback)
{
    const auto& path = entry.path();

    try {
        const auto filename = path.filename().string();
        std::smatch match;
        if (!std::regex_match(filename, match, re)) {
            return {};
        }

        if (!entry.is_regular_file() && !entry.is_block_file()) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << path << " is not a file or a block device");
        }

        if (match.size() < 2) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << "path " << path << " accepted but regexp "
                                 << pathConfig.GetPathRegExp()
                                 << " doesn't contain any group of digits");
        }

        const ui32 deviceNumber = std::stoul(match[1].str());
        if (!deviceNumber) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << path << ": the device number can't be zero");
        }

        const ui64 fileSize = GetFileLength(path);
        const ui32 blockSize = GetBlockSize(path);

        return callback(
            TString{path.string()},
            pathConfig,
            deviceNumber,
            blockSize,
            fileSize);
    } catch (...) {
        return MakeError(
            E_FAIL,
            TStringBuilder() << "Can't scan device " << path << ": "
                             << CurrentExceptionMessage());
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TVector<NProto::TError> FindDevices(
    const NProto::TStorageDiscoveryConfig& config,
    const THashSet<TString>& allowedPaths,
    TDeviceCallback cb)
{
    namespace NFs = std::filesystem;

    TVector<NProto::TError> errors;

    for (const auto& p: config.GetPathConfigs()) {
        try {
            const NFs::path pathRegExp = std::string{p.GetPathRegExp()};

            const std::regex re{
                pathRegExp.filename().string(),
                std::regex_constants::ECMAScript};

            for (const auto& entry:
                 NFs::directory_iterator{pathRegExp.parent_path()})
            {
                const auto& path = entry.path();
                if (allowedPaths && !allowedPaths.contains(path.c_str())) {
                    continue;
                }

                auto error = ScanDevice(entry, re, p, cb);
                if (HasError(error)) {
                    errors.push_back(std::move(error));
                }
            }
        } catch (...) {
            errors.push_back(MakeError(
                E_FAIL,
                TStringBuilder() << "Can't scan path " << p.GetPathRegExp()
                                 << ": " << CurrentExceptionMessage()));
        }
    }

    return errors;
}

}   // namespace NCloud::NBlockStore::NStorage
