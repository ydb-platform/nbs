#include "shard_factory.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/mem/memshard.h>

#include <silk/util/logger.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TFileSystemShardFactoryStub final: public IFileSystemShardFactory
{
public:
    TResultOrError<IFileSystemShardPtr> CreateShard(
        const TString& fileSystemId,
        const TString& clientId,
        const NCloud::NProto::NFastShard::TFastShardConfig& config,
        ui32 shardNo,
        ui64 generation) override
    {
        Y_UNUSED(fileSystemId);
        Y_UNUSED(clientId);
        Y_UNUSED(generation);

        if (config.HasPersistentConfig()) {
            return MakeError(E_NOT_IMPLEMENTED, "factory stub");
        }

        return CreateMemFileSystemShard(shardNo, config.GetMemConfig());
    }

    void Start() override
    {
    }

    void Stop() override
    {
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardFactoryPtr CreateFileSystemShardFactory(bool runtimeEnabled)
{
    Y_UNUSED(runtimeEnabled);

    return std::make_shared<TFileSystemShardFactoryStub>();
}

}   // namespace NCloud::NFastShard
