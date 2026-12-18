#include "shard_factory.h"

#include "group_factory.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/mem/memshard.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TFileSystemShardFactory final: public IFileSystemShardFactory
{
private:
    const bool RuntimeEnabled;

    TAdaptiveLock Lock;
    TVector<std::weak_ptr<IFileSystemShard>> Registry;

public:
    explicit TFileSystemShardFactory(bool runtimeEnabled)
        : RuntimeEnabled(runtimeEnabled)
    {}

    TResultOrError<IFileSystemShardPtr> CreateShard(
        const TString& fileSystemId,
        const TString& clientId,
        const NCloud::NProto::NFastShard::TFastShardConfig& config,
        ui32 shardNo,
        ui64 generation) override
    {
        if (!config.HasPersistentConfig()) {
            return CreateMemFileSystemShard(shardNo, config.GetMemConfig());
        }

        if (!RuntimeEnabled) {
            return CreateFileSystemShardStub();
        }

        auto storageGroup = CreateStorageGroup(
            clientId,
            config.GetPersistentConfig());
        if (HasError(storageGroup)) {
            return storageGroup.GetError();
        }

        auto shard = CreateHashTableIndexFileSystemShard(
            fileSystemId,
            shardNo,
            generation,
            storageGroup.ExtractResult(),
            config.GetPersistentConfig());

        with_lock (Lock) {
            Registry.push_back(shard);
        }

        return shard;
    }

    void Start() override
    {
    }

    void Stop() override
    {
        TVector<std::weak_ptr<IFileSystemShard>> registry;
        with_lock (Lock) {
            std::swap(registry, Registry);
        }

        for (auto& x: registry) {
            auto shard = x.lock();
            if (!shard) {
                continue;
            }

            shard->TearDown();
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardFactoryPtr CreateFileSystemShardFactory(bool runtimeEnabled)
{
    return std::make_shared<TFileSystemShardFactory>(runtimeEnabled);
}

}   // namespace NCloud::NFastShard
