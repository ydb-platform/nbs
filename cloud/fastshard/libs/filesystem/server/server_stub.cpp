#include "server.h"

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TServer: public IFileSystemServer
{
public:
    explicit TServer(ui16 port)
    {
        Y_UNUSED(port);
    }

    void Start() override
    {}

    void Stop() override
    {}

    void RegisterShard(
        const TString& fileSystemId,
        IFileSystemShardPtr shard) override
    {
        Y_UNUSED(fileSystemId);
        Y_UNUSED(shard);
    }

    void UnregisterShard(const TString& fileSystemId) override
    {
        Y_UNUSED(fileSystemId);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileSystemServerPtr CreateFileSystemServer(ui16 port)
{
    return std::make_unique<TServer>(port);
}

}   // namespace NCloud::NFastShard
