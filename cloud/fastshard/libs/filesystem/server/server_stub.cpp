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
        IFileSystemShardPtr shard,
        ui32 generation) override
    {
        Y_UNUSED(fileSystemId);
        Y_UNUSED(shard);
        Y_UNUSED(generation);
    }

    void UnregisterShard(const TString& fileSystemId, ui32 generation) override
    {
        Y_UNUSED(fileSystemId);
        Y_UNUSED(generation);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileSystemServerPtr CreateFileSystemServer(ui16 port)
{
    return std::make_unique<TServer>(port);
}

}   // namespace NCloud::NFastShard
