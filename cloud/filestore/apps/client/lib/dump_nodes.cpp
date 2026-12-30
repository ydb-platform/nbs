#include "command.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>
#include <cloud/filestore/public/api/protos/action.pb.h>
#include <cloud/filestore/public/api/protos/fs.pb.h>

#include <cloud/storage/core/libs/common/media.h>

#include <util/generic/hash_set.h>
#include <util/generic/vector.h>

#include <google/protobuf/util/json_util.h>

namespace NCloud::NFileStore::NClient {

namespace {

////////////////////////////////////////////////////////////////////////////////

// Dumps the ids and sizes of all files, tablet by tablet. This is the input for
// offline modelling of the data layout (ranges, blobs, compaction).
//
// The names are not printed. See doc/filestore/design/cli/dumpnodes.md for the
// output format.
class TDumpNodesCommand final
    : public TFileStoreCommand
{
private:
    struct TTotals
    {
        ui64 Nodes = 0;
        ui64 Files = 0;
        ui64 Bytes = 0;
        ui64 Blocks = 0;
    };

    ui32 PageSize = 0;
    ui32 DelayMs = 0;

    ui32 BlockSize = 0;
    TString MediaKind;

public:
    TDumpNodesCommand()
    {
        Opts.AddLongOption(
                "page-size",
                "max size of the names in one ListNodes response, in bytes")
            .RequiredArgument("NUM")
            .DefaultValue(64 * 1024)
            .StoreResult(&PageSize);

        Opts.AddLongOption("delay-ms", "delay after each ListNodes request")
            .RequiredArgument("NUM")
            .DefaultValue(10)
            .StoreResult(&DelayMs);
    }

    bool Execute() override
    {
        auto infoRequest = CreateRequest<NProto::TGetFileStoreInfoRequest>();
        const auto info = WaitFor(Client->GetFileStoreInfo(
            PrepareCallContext(FileSystemId),
            std::move(infoRequest)));
        CheckResponse(info);

        BlockSize = info.GetFileStore().GetBlockSize();
        Y_ENSURE(BlockSize, "block size is not set");
        MediaKind = MediaKindToString(
            static_cast<NCloud::NProto::EStorageMediaKind>(
                info.GetFileStore().GetStorageMediaKind()));

        NProtoPrivate::TGetFileSystemTopologyRequest topologyRequest;
        topologyRequest.SetFileSystemId(FileSystemId);
        NProtoPrivate::TGetFileSystemTopologyResponse topology;
        ExecuteAction("getfilesystemtopology", topologyRequest, &topology);

        if (topology.GetShardNo()) {
            // Only this shard. It may know the ids of the other shards.
            DumpTablet(FileSystemId, ClientId, true /* isShard */);
            return true;
        }

        DumpTablet(FileSystemId, ClientId, false /* isShard */);
        // TODO(#8034): switch to shard topology
        for (const auto& shardId: topology.GetShardFileSystemIds()) {
            DumpTablet(shardId, shardId + "::" + ClientId, true /* isShard */);
        }

        return true;
    }

private:
    // Returns the response as JSON
    template <typename TRequest, typename TResponse>
    TString ExecuteAction(
        const TString& action,
        const TRequest& requestProto,
        TResponse* responseProto)
    {
        TString input;
        google::protobuf::util::MessageToJsonString(requestProto, &input);

        auto callContext = PrepareCallContext(FileSystemId);
        auto request = std::make_shared<NProto::TExecuteActionRequest>();
        request->SetAction(action);
        request->SetInput(std::move(input));
        request->MutableHeaders()->SetRequestId(callContext->RequestId);

        auto response = WaitFor(
            Client->ExecuteAction(std::move(callContext), std::move(request)));
        CheckResponse(response);

        Y_ENSURE(
            google::protobuf::util::JsonStringToMessage(
                response.GetOutput(),
                responseProto).ok(),
            "failed to parse the response of " << action);

        return response.GetOutput();
    }

    void DumpTablet(const TString& fsId, const TString& clientId, bool isShard)
    {
        STORAGE_INFO("Dumping " << fsId);

        NProtoPrivate::TGetStorageStatsRequest statsRequest;
        statsRequest.SetFileSystemId(fsId);
        statsRequest.SetMode(NProtoPrivate::STATS_REQUEST_MODE_GET_ONLY_SELF);
        NProtoPrivate::TGetStorageStatsResponse statsResponse;
        const auto statsJson =
            ExecuteAction("getstoragestats", statsRequest, &statsResponse);

        Cout << "T\t" << fsId << "\t" << BlockSize << "\t" << MediaKind << "\n"
             << "S\t" << statsJson << "\n";

        // The main tablet of a sharded filesystem usually has the whole
        // directory tree but no data, there is no need to walk the tree then.
        const auto& stats = statsResponse.GetStats();
        const bool hasData = stats.GetMixedBlocksCount()
            || stats.GetFreshBlocksCount()
            || stats.GetFreshBytesCount();

        TTotals totals;
        if (hasData) {
            auto sessionGuard = CreateCustomSession(fsId, clientId);
            DumpNodes(sessionGuard.AccessSession(), fsId, isShard, &totals);
        }

        Cout << "E\t" << fsId
             << "\t" << (hasData ? "listed" : "nodata")
             << "\t" << totals.Nodes
             << "\t" << totals.Files
             << "\t" << totals.Bytes
             << "\t" << totals.Blocks
             << Endl;

        STORAGE_INFO("Dumped " << fsId << ", files: " << totals.Files
            << ", bytes: " << totals.Bytes);
    }

    void DumpNodes(
        ISession& session,
        const TString& fsId,
        bool isShard,
        TTotals* totals)
    {
        // Nodes with several hard links are listed several times.
        THashSet<ui64> hardLinked;
        TVector<ui64> directories = {RootNodeId};

        while (directories) {
            const ui64 parentId = directories.back();
            directories.pop_back();

            TString cookie;
            do {
                auto response = ListPage(session, fsId, parentId, cookie);
                if (response.GetError().GetCode() ==
                    MAKE_FILESTORE_ERROR(NProto::E_FS_NOENT))
                {
                    // The directory was removed after we had seen it.
                    STORAGE_INFO("Directory " << parentId << " not found");
                    break;
                }
                CheckResponse(response);

                for (const auto& node: response.GetNodes()) {
                    if (node.GetShardFileSystemId()) {
                        // Will be listed in its own shard.
                        continue;
                    }

                    if (node.GetType() == NProto::E_DIRECTORY_NODE) {
                        ++totals->Nodes;
                        // All nodes of a shard are the children of its root.
                        // The other directories have only external refs.
                        if (!isShard) {
                            directories.push_back(node.GetId());
                        }
                        continue;
                    }

                    if (node.GetLinks() > 1
                            && !hardLinked.insert(node.GetId()).second)
                    {
                        continue;
                    }

                    // Symlinks have size too, UsedBlocksCount includes them.
                    const ui64 size = node.GetSize();
                    ++totals->Nodes;
                    totals->Blocks +=
                        size / BlockSize + (size % BlockSize ? 1 : 0);
                    if (node.GetType() != NProto::E_REGULAR_NODE) {
                        continue;
                    }

                    ++totals->Files;
                    totals->Bytes += size;
                    Cout << "N\t" << node.GetId() << "\t" << size << "\n";
                }

                cookie = response.GetCookie();
                InterruptibleSleep(TDuration::MilliSeconds(DelayMs));
            } while (cookie);
        }
    }

    NProto::TListNodesResponse ListPage(
        ISession& session,
        const TString& fsId,
        ui64 parentId,
        const TString& cookie)
    {
        auto request = CreateRequest<NProto::TListNodesRequest>();
        request->SetFileSystemId(fsId);
        request->MutableHeaders()->SetDisableMultiTabletForwarding(true);
        request->SetNodeId(parentId);
        request->SetCookie(cookie);
        request->SetMaxBytes(PageSize);

        return WaitFor(session.ListNodes(
            PrepareCallContext(fsId),
            std::move(request)));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewDumpNodesCommand()
{
    return std::make_shared<TDumpNodesCommand>();
}

}   // namespace NCloud::NFileStore::NClient
