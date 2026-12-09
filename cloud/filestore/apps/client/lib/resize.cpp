#include "command.h"

#include "performance_profile_params.h"

namespace NCloud::NFileStore::NClient {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TResizeCommand final
    : public TFileStoreCommand
{
private:
    const TPerformanceProfileParams PerformanceProfileParams;

    ui64 BlocksCount = 0;
    bool Force = false;
    TMaybe<ui32> ShardCount;
    TMaybe<ui32> FastShardCount;
    bool EnableStrictFileSystemSizeEnforcement = false;
    bool EnableDirectoryCreationInShards = false;
    bool ForceDirectoryCreationInShards = false;
    ui32 ConfigVersion = 0;

public:
    TResizeCommand()
        : PerformanceProfileParams(Opts)
    {
        Opts.AddLongOption("blocks-count")
            .Required()
            .RequiredArgument("NUM")
            .StoreResult(&BlocksCount);

        Opts.AddLongOption("force")
            .StoreTrue(&Force)
            .Help("force flag allows to decrease the size of the file store");

        Opts.AddLongOption("shard-count")
            .RequiredArgument("NUM")
            .Help(
                "explicitly specifies the required shard count, 0 means no "
                "shards")
            .StoreResult(&ShardCount);

        Opts.AddLongOption("fast-shard-count")
            .RequiredArgument("NUM")
            .Help(
                "explicitly specifies the required fast shard count, 0 means "
                "no fast shards")
            .StoreResult(&FastShardCount);

        Opts.AddLongOption("enable-strict")
            .StoreTrue(&EnableStrictFileSystemSizeEnforcement)
            .Help("enable strict file system size enforcement");

        Opts.AddLongOption("enable-directory-creation-in-shards")
            .StoreTrue(&EnableDirectoryCreationInShards)
            .Help("enable directory creation in shards");

        Opts.AddLongOption("force-directory-creation-in-shards")
            .StoreTrue(&ForceDirectoryCreationInShards)
            .Help("force directory creation in shards");

        Opts.AddLongOption("config-version")
            .StoreResult(&ConfigVersion);
    }

    bool Execute() override
    {
        auto callContext = PrepareCallContext();

        auto request = std::make_shared<NProto::TResizeFileStoreRequest>();
        request->SetFileSystemId(FileSystemId);
        request->SetBlocksCount(BlocksCount);
        request->SetForce(Force);
        if (ShardCount) {
            request->SetShardCount(*ShardCount);
        }
        if (FastShardCount) {
            request->SetFastShardCount(*FastShardCount);
        }
        request->SetEnableStrictFileSystemSizeEnforcement(
            EnableStrictFileSystemSizeEnforcement);
        request->SetEnableDirectoryCreationInShards(
            EnableDirectoryCreationInShards);
        request->SetForceDirectoryCreationInShards(
            ForceDirectoryCreationInShards);
        request->SetConfigVersion(ConfigVersion);

        PerformanceProfileParams.FillRequest(*request);

        auto response = WaitFor(
            Client->ResizeFileStore(
                std::move(callContext),
                std::move(request)));

        if (HasError(response)) {
            STORAGE_THROW_SERVICE_ERROR(response.GetError());
        }

        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewResizeCommand()
{
    return std::make_shared<TResizeCommand>();
}

}   // namespace NCloud::NFileStore::NClient
