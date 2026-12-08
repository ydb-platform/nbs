#pragma once

#include "client.h"

#include <cloud/fastshard/libs/filesystem/server/protos/fastshard.pb.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>
#include <util/system/types.h>

#include <memory>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

class IFileSystemAsyncEndpoint
{
public:
    virtual ~IFileSystemAsyncEndpoint() = default;

    // Spawn a fiber to execute the round-trip and return its result.
    // Concurrent calls on the same endpoint are not supported; callers
    // must serialize sends.
    virtual NThreading::TFuture<NProto::NFastShard::NFileSystem::TResponse>
    Send(NProto::NFastShard::NFileSystem::TRequest req) = 0;
};

using IFileSystemAsyncEndpointPtr = std::shared_ptr<IFileSystemAsyncEndpoint>;

class IFileSystemAsyncClient
{
public:
    virtual ~IFileSystemAsyncClient() = default;

public:
    // Returns a future that resolves to a connected endpoint on success,
    // or to nullptr if the connection could not be established.
    virtual NThreading::TFuture<IFileSystemAsyncEndpointPtr> Connect(
        const TString& host,
        ui16 port) = 0;
};

// TFuture-based wrapper around TFileSystemClient. May be called from any
// thread. Requires silk::FiberScheduler to be initialized.
class TFileSystemAsyncClient: public IFileSystemAsyncClient
{
public:
    TFileSystemAsyncClient();

public:
    NThreading::TFuture<IFileSystemAsyncEndpointPtr> Connect(
        const TString& host,
        ui16 port) override;

private:
    std::shared_ptr<TFileSystemClient> Client;
};

}   // namespace NCloud::NFastShard
