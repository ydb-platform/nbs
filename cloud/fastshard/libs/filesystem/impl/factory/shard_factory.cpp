#include "shard_factory.h"

#include "group_factory.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/mem/memshard.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <silk/util/logger.h>

#include <util/system/spinlock.h>

#include <mutex>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TFileSystemShardFactory final: public IFileSystemShardFactory
{
private:
    static constexpr ui64 CreationsPerCleanup = 1000;

    const bool RuntimeEnabled;

    TAdaptiveLock Lock;
    TVector<std::weak_ptr<IFileSystemShard>> Registry;
    ui64 ShardsCreated = 0;
    bool Stopped = false;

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
        std::lock_guard g(Lock);

        if (Stopped) {
            return MakeError(E_INVALID_STATE, "factory stopped");
        }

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

        Registry.push_back(shard);

        if (++ShardsCreated % CreationsPerCleanup == 0) {
            CleanupRegistry();
        }

        return shard;
    }

    void Start() override
    {
    }

    void Stop() override
    {
        TVector<std::weak_ptr<IFileSystemShard>> registry;
        {
            std::lock_guard g(Lock);
            Registry.swap(registry);
            Stopped = true;
        }

        //
        // Start tear-down in parallel for all shards.
        //

        TVector<NThreading::TFuture<NProto::TError>> results;
        TVector<IFileSystemShardPtr> shards;
        for (auto& x: registry) {
            auto shard = x.lock();
            if (!shard) {
                continue;
            }

            results.push_back(shard->TearDown());

            //
            // Saving a strong pointer to the shard - we must make sure that the
            // shard doesn't die while its tear-down is still in progress.
            //

            shards.push_back(std::move(shard));
        }

        //
        // Wait for results.
        //

        for (auto& f: results) {
            auto error = f.GetValueSync();
            if (HasError(error)) {
                SILK_ERROR(
                    "Shard teardown failed: %s",
                    FormatError(error).c_str());
            }
        }
    }

private:
    void CleanupRegistry()
    {
        TVector<std::weak_ptr<IFileSystemShard>> registry;
        for (auto& x: Registry) {
            auto shard = x.lock();
            if (shard) {
                registry.push_back(shard);
            }
        }

        Registry.swap(registry);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardFactoryPtr CreateFileSystemShardFactory(bool runtimeEnabled)
{
    return std::make_shared<TFileSystemShardFactory>(runtimeEnabled);
}

}   // namespace NCloud::NFastShard
