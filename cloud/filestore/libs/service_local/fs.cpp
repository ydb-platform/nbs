#include "fs.h"

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

TLocalFileSystemCounters::TLocalFileSystemCounters(
        NMonitoring::TDynamicCounters& counters)
    : MaxHandlePerSessionCount(counters.GetCounter("MaxHandlePerSessionCount"))
    , SessionFileHandleLimitRejectedCount(counters.GetCounter(
          "SessionFileHandleLimitRejectedCount",
          true /* derivative */))
{}

////////////////////////////////////////////////////////////////////////////////

TLocalFileSystem::TLocalFileSystem(
        TLocalFileStoreConfigPtr config,
        NProto::TFileStore store,
        TFsPath root,
        TFsPath statePath,
        ITimerPtr timer,
        ISchedulerPtr scheduler,
        ILoggingServicePtr logging,
        IFileIOServicePtr fileIOService,
        TLocalFileSystemCountersPtr counters)
    : Config(std::move(config))
    , RootPath(std::move(root))
    , StatePath(std::move(statePath))
    , Timer(std::move(timer))
    , Scheduler(std::move(scheduler))
    , Logging(std::move(logging))
    , FileIOService(std::move(fileIOService))
    , Counters(std::move(counters))
    , Store(std::move(store))
{
    Log = Logging->CreateLog(Store.GetFileSystemId());

    STORAGE_INFO(
        "LocalFileSystemId=" << Store.GetFileSystemId() <<
        ", Config=[" << Config->DumpStr() <<
        "]");

    ScheduleCleanupSessions();
}

////////////////////////////////////////////////////////////////////////////////

NProto::TGetFileStoreInfoResponse TLocalFileSystem::GetFileStoreInfo(
    const NProto::TGetFileStoreInfoRequest& request)
{
    STORAGE_TRACE("GetFileStoreInfo " << ProtoMessagePrinter.ToString(request));

    NProto::TGetFileStoreInfoResponse response;
    response.MutableFileStore()->CopyFrom(Store);

    return response;
}

NProto::TStatFileStoreResponse TLocalFileSystem::StatFileStore(
    const NProto::TStatFileStoreRequest& request)
{
    STORAGE_TRACE("StatFileStore " << ProtoMessagePrinter.ToString(request));

    auto session = GetSession(request);
    auto node = session->LookupNode(RootNodeId);
    if (!node) {
        return TErrorResponse(ErrorInvalidTarget(RootNodeId));
    }

    auto statfs = node->StatFs();

    NProto::TStatFileStoreResponse response;

    auto* fileStore = response.MutableFileStore();
    fileStore->CopyFrom(Store);
    fileStore->SetBlockSize(statfs.BlockSize);
    fileStore->SetBlocksCount(statfs.TotalBlocks);
    fileStore->SetNodesCount(statfs.TotalFiles);

    auto* stats = response.MutableStats();
    stats->SetUsedNodesCount(statfs.TotalFiles - statfs.FreeFiles);
    stats->SetUsedBlocksCount(statfs.TotalBlocks - statfs.FreeBlocks);

    return response;
}

NProto::TCreateCheckpointResponse TLocalFileSystem::CreateCheckpoint(
    const NProto::TCreateCheckpointRequest& request)
{
    STORAGE_TRACE("CreateCheckpoint " << ProtoMessagePrinter.ToString(request));

    // TODO
    return {};
}

NProto::TDestroyCheckpointResponse TLocalFileSystem::DestroyCheckpoint(
    const NProto::TDestroyCheckpointRequest& request)
{
    STORAGE_TRACE(
        "DestroyCheckpoint " << ProtoMessagePrinter.ToString(request));

    // TODO
    return {};
}

NProto::TCreateQuotaResponse TLocalFileSystem::CreateQuota(
    const NProto::TCreateQuotaRequest& request)
{
    STORAGE_TRACE("CreateQuota " << ProtoMessagePrinter.ToString(request));

    NProto::TCreateQuotaResponse response;
    *response.MutableError() = MakeError(
        E_NOT_IMPLEMENTED,
        "quotas are not supported by the local service");
    return response;
}

NProto::TUpdateQuotaResponse TLocalFileSystem::UpdateQuota(
    const NProto::TUpdateQuotaRequest& request)
{
    STORAGE_TRACE("UpdateQuota " << ProtoMessagePrinter.ToString(request));

    NProto::TUpdateQuotaResponse response;
    *response.MutableError() = MakeError(
        E_NOT_IMPLEMENTED,
        "quotas are not supported by the local service");
    return response;
}

NProto::TDeleteQuotaResponse TLocalFileSystem::DeleteQuota(
    const NProto::TDeleteQuotaRequest& request)
{
    STORAGE_TRACE("DeleteQuota " << ProtoMessagePrinter.ToString(request));

    NProto::TDeleteQuotaResponse response;
    *response.MutableError() = MakeError(
        E_NOT_IMPLEMENTED,
        "quotas are not supported by the local service");
    return response;
}

NProto::TListQuotasResponse TLocalFileSystem::ListQuotas(
    const NProto::TListQuotasRequest& request)
{
    STORAGE_TRACE("ListQuotas " << ProtoMessagePrinter.ToString(request));

    NProto::TListQuotasResponse response;
    *response.MutableError() = MakeError(
        E_NOT_IMPLEMENTED,
        "quotas are not supported by the local service");
    return response;
}

////////////////////////////////////////////////////////////////////////////////

void ConvertStats(const NLowLevel::TFileStatEx& stat, NProto::TNodeAttr& node)
{
    if (S_ISREG(stat.Mode)) {
        node.SetType(NProto::E_REGULAR_NODE);
    } else if (S_ISDIR(stat.Mode)) {
        node.SetType(NProto::E_DIRECTORY_NODE);
    } else if (S_ISLNK(stat.Mode)) {
        node.SetType(NProto::E_LINK_NODE);
    } else if (S_ISSOCK(stat.Mode)) {
        node.SetType(NProto::E_SOCK_NODE);
    } else if (S_ISFIFO(stat.Mode)) {
        node.SetType(NProto::E_FIFO_NODE);
     } else if (S_ISCHR(stat.Mode)) {
        node.SetType(NProto::E_CHARDEV_NODE);
     } else if (S_ISBLK(stat.Mode)) {
        node.SetType(NProto::E_BLOCKDEV_NODE);
     }  else {
        STORAGE_THROW_SERVICE_ERROR(E_IO) << "invalid stats";
    }

    node.SetId(stat.INode);
    node.SetMode(stat.Mode & ~(S_IFMT));
    node.SetUid(stat.Uid);
    node.SetGid(stat.Gid);
    node.SetSize(stat.Size);
    node.SetATime(TInstant::Seconds(stat.ATime).MicroSeconds());
    node.SetMTime(TInstant::Seconds(stat.MTime).MicroSeconds());
    node.SetCTime(TInstant::Seconds(stat.CTime).MicroSeconds());
    node.SetLinks(stat.NLinks);
    node.SetDevId(stat.Dev);
}

}   // namespace NCloud::NFileStore
