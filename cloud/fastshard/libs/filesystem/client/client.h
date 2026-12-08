#pragma once

#include <cloud/fastshard/libs/filesystem/server/protos/fastshard.pb.h>

#include <util/system/types.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

class IFileSystemEndpoint
{
public:
    virtual ~IFileSystemEndpoint() = default;

    virtual NProto::NFastShard::NFileSystem::TResponse Send(
        const NProto::NFastShard::NFileSystem::TRequest& req) = 0;
};

// Async TCP client for the fastshard server.
// Uses silk's non-blocking poll + io_uring under the hood.
// Must be called from a silk fiber context.
class TFileSystemClient
{
public:
    std::shared_ptr<IFileSystemEndpoint> Connect(
        const TString& host,
        ui16 port);
};

}   // namespace NCloud::NFastShard
