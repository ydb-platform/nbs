#include "utils.h"

#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/system/error.h>

#include <sys/stat.h>
#include <sys/sysmacros.h>

#include <cerrno>
#include <filesystem>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

static bool IsTcpAddress(int family)
{
    return family == AF_INET || family == AF_INET6;
}

static bool IsUnixAddress(int family)
{
    return family == AF_UNIX;
}

bool IsTcpAddress(const NAddr::IRemoteAddr& addr)
{
    return IsTcpAddress(addr.Addr()->sa_family);
}

bool IsTcpAddress(const TNetworkAddress& addr)
{
    return IsTcpAddress(addr.Begin()->ai_family);
}

bool IsUnixAddress(const TNetworkAddress& addr)
{
    return IsUnixAddress(addr.Begin()->ai_family);
}

TString PrintHostAndPort(const TNetworkAddress& addr)
{
    TStringStream out;
    for (auto it = addr.Begin(), end = addr.End(); it != end; ++it) {
        out << NAddr::PrintHostAndPort(NAddr::TAddrInfo(&*it));
        out << " ";
    }
    return out.Str();
}

TString FindFreeNbdDevice(const TString& sysBlockDir)
{
    auto sysBlockItems = std::filesystem::directory_iterator{
        sysBlockDir.c_str()};

    for (const auto& entry: sysBlockItems) {
        if (!entry.is_directory()) {
            continue;
        }
        TString nbd = entry.path().filename().string();
        if (!nbd.StartsWith("nbd")) {
            continue;
        }

        if (std::filesystem::exists(entry.path() / "pid")) {
            continue;
        }

        return "/dev/" + nbd;
    }

    return "";
}

// get device size using sysfs, so we won't hang on a frozen queue. treat
// missing path as retriable during device startup
TResultOrError<ui64> GetDeviceSize(const TString& devicePath)
{
    struct stat st = {};
    if (stat(devicePath.c_str(), &st) < 0) {
        const auto error = LastSystemError();
        return MakeError(
            error == ENOENT ? E_REJECTED : MAKE_SYSTEM_ERROR(error),
            TStringBuilder() << "Cannot stat NBD device " << devicePath);
    }
    if (!S_ISBLK(st.st_mode)) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "Not a block device: " << devicePath);
    }
    const TString size = TStringBuilder()
                         << "/sys/dev/block/" << major(st.st_rdev) << ':'
                         << minor(st.st_rdev) << "/size";
    auto result = SafeExecute<TResultOrError<ui64>>([&] {
        TFileInput input(size);
        ui64 sectors = 0;
        input >> sectors;
        return sectors * SECTOR_SIZE;
    });
    if (result.GetError().GetCode() == MAKE_SYSTEM_ERROR(ENOENT)) {
        return MakeError(E_REJECTED, result.GetError().GetMessage());
    }
    return result;
}

}   // namespace NCloud::NBlockStore::NBD
