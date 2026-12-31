#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/block_data_ref.h>
#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/buffer.h>
#include <util/generic/string.h>
#include <util/network/address.h>
#include <util/network/socket.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

constexpr auto MOUNT_INFO_FILE = "/proc/self/mountinfo";
constexpr auto SYS_BLOCK_DIR = "/sys/block/";
constexpr TStringBuf DEVICE_PREFIX = "/dev/nbd";
constexpr ui64 SECTOR_SIZE = 512;

////////////////////////////////////////////////////////////////////////////////

inline TStringBuf AsStringBuf(const TBuffer& buffer)
{
    return { buffer.Data(), buffer.Size() };
}

inline TBlockDataRef AsBlockDataRef(const TBuffer& buffer)
{
    if (buffer.Empty()) {
        return {};
    }
    return { buffer.Data(), buffer.Size() };
}

bool IsTcpAddress(const NAddr::IRemoteAddr& addr);
bool IsTcpAddress(const TNetworkAddress& addr);
bool IsUnixAddress(const TNetworkAddress& addr);
TString PrintHostAndPort(const TNetworkAddress& addr);
TString FindFreeNbdDevice(const TString& sysBlockDir = SYS_BLOCK_DIR);
TResultOrError<ui64> GetDeviceSize(const TString& devicePath);

}   // namespace NCloud::NBlockStore::NBD
