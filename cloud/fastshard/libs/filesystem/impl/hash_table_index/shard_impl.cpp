#include "shard_impl.h"

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/simple_template.h>

#include <library/cpp/json/writer/json.h>
#include <library/cpp/resource/resource.h>

#include <util/string/cast.h>
#include <util/system/align.h>

#include <mutex>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DefaultMaxCachedDataSize = 1_GB; // pretty modest, makes sense to
                                                // override, doesn't affect the
                                                // layout
constexpr ui64 DefaultSessionsPerGroup = 100'000; // a pretty large amount,
                                                  // it's very unlikely that
                                                  // we'd need this much

//
// The handle table is sized for this many handles per node the node table
// can hold.
//

constexpr ui64 HandlesPerNode = 10;

//
// The page allocator bitmap uses whole bytes: the bits of the last partial
// byte would be lost, see TPersistentBitmap.
//

constexpr ui64 DataPageClusterCountAlignment = 8;

////////////////////////////////////////////////////////////////////////////////

//
// Finds the largest data area which fits into the expected group capacity
// together with the metadata. The page index and the page allocator bitmap
// grow with the data area. The data area follows the metadata, aligned to the
// page cluster size, see TPageAllocator::Init. The page cluster count is
// aligned to DataPageClusterCountAlignment.
//

ui64 CalcDataPageClusterCount(
    ui64 capacityPageCount,
    ui64 fixedMetadataPageCount,
    ui32 pageSize)
{
    const auto calcTotalPageCount = [&](ui64 pageClusterCount)
    {
        const ui64 metadataPageCount = fixedMetadataPageCount
            + THashTablePageIndex::CalcRequiredPageCount(
                pageClusterCount,
                pageSize)
            + TPageAllocator::CalcRequiredPageCount(
                pageClusterCount,
                pageSize);
        return RoundUp(metadataPageCount, PageClusterPageCount)
            + pageClusterCount * PageClusterPageCount;
    };

    //
    // The total page count grows with the page cluster count, so the largest
    // page cluster count which fits is found by a binary search.
    //

    ui64 lo = 0;
    ui64 hi = capacityPageCount / PageClusterPageCount;
    while (lo < hi) {
        const ui64 mid = lo + (hi - lo + 1) / 2;
        if (calcTotalPageCount(mid) <= capacityPageCount) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }

    return AlignDown(lo, DataPageClusterCountAlignment);
}

////////////////////////////////////////////////////////////////////////////////

void DumpLayoutComponentsJson(
    IOutputStream& out,
    const TVector<TComponentLayout>& components,
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config)
{
    NJsonWriter::TBuf writer(NJsonWriter::HEM_DONT_ESCAPE_HTML, &out);

    writer.BeginObject();
    writer.WriteKey("components");
    writer.BeginList();
    for (const auto& c: components) {
        writer.BeginObject();
        writer.WriteKey("name");
        writer.WriteString(c.Name);
        writer.WriteKey("offsetBytes");
        writer.WriteULongLong(c.OffsetBytes);
        writer.WriteKey("sizeBytes");
        writer.WriteULongLong(c.SizeBytes);
        writer.WriteKey("slotSize");
        writer.WriteULongLong(c.SlotSize);
        writer.WriteKey("slotCount");
        writer.WriteULongLong(c.SlotCount);
        if (c.Component) {
            writer.WriteKey("description");
            writer.WriteString(c.Component->Describe());
        }
        writer.EndObject();
    }
    writer.EndList();

    writer.WriteKey("storageGroups");
    writer.BeginList();
    for (const auto& group: config.GetStorageGroups()) {
        writer.BeginObject();
        writer.WriteKey("type");
        writer.WriteString(
            NCloud::NProto::NFastShard::EFastShardStorageKind_Name(
                group.GetType()));
        writer.WriteKey("devices");
        writer.BeginList();
        for (const auto& device: group.GetDevices()) {
            writer.BeginObject();
            writer.WriteKey("host");
            writer.WriteString(device.GetHost());
            writer.WriteKey("port");
            writer.WriteULongLong(device.GetPort());
            writer.WriteKey("deviceId");
            writer.WriteString(device.GetDeviceId());
            writer.EndObject();
        }
        writer.EndList();
        writer.EndObject();
    }
    writer.EndList();
    writer.EndObject();
}

void DumpLayoutComponentsHtml(
    IOutputStream& out,
    const TVector<TComponentLayout>& components,
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config)
{
    TVector<TTemplateVars> componentRows;
    componentRows.reserve(components.size());
    for (const auto& c: components) {
        componentRows.push_back({
            {"NAME", c.Name},
            {"OFFSET_BYTES", ToString(c.OffsetBytes)},
            {"SIZE_BYTES", ToString(c.SizeBytes)},
            {"SLOT_SIZE", ToString(c.SlotSize)},
            {"SLOT_COUNT", ToString(c.SlotCount)},
            {
                "DESCRIPTION",
                c.Component ? ToString(c.Component->Describe()) : "none"
            },
        });
    }

    //
    // The template engine's loop arrays are flat, so the group/device
    // hierarchy is flattened into one row per device with its group's
    // number and type repeated.
    //

    TVector<TTemplateVars> deviceRows;
    for (size_t groupNo = 0; groupNo < config.StorageGroupsSize(); ++groupNo) {
        const auto& group = config.GetStorageGroups(groupNo);
        for (const auto& device: group.GetDevices()) {
            deviceRows.push_back({
                {"GROUP_NO", ToString(groupNo)},
                {"GROUP_TYPE",
                 NCloud::NProto::NFastShard::EFastShardStorageKind_Name(
                     group.GetType())},
                {"HOST", device.GetHost()},
                {"PORT", ToString(device.GetPort())},
                {"DEVICE_ID", device.GetDeviceId()},
            });
        }
    }

    OutputTemplate(
        NResource::Find("fastshard/html/layout.html"),
        {
            {"STYLE", NResource::Find("fastshard/css/layout.css")},
            {"SCRIPT", NResource::Find("fastshard/js/layout.js")},
        },
        {
            {"COMPONENTS", std::move(componentRows)},
            {"DEVICES", std::move(deviceRows)},
        },
        out);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

silk::LogLevel LogLevel(const NProto::TError& e)
{
    switch (e.GetCode()) {
        case E_FS_EXIST:
        case E_FS_NOENT:
        case E_FS_WOULDBLOCK: return silk::LogLevel::DEBUG;
        case E_REJECTED: return silk::LogLevel::WARN;
        default: break;
    }

    return silk::LogLevel::ERROR;
}

////////////////////////////////////////////////////////////////////////////////

THashTableIndexShardImpl::THashTableIndexShardImpl(
        TString fileSystemId,
        ui32 shardNo,
        ui64 generation,
        IStorageGroupPtr storageGroup,
        NCloud::NProto::NFastShard::TPersistentFastShardConfig config)
    : FileSystemId(std::move(fileSystemId))
    , ShardNo(shardNo)
    , Generation(generation)
    , Config(std::move(config))
    , PageSize(Config.GetPageSize() ? Config.GetPageSize() : DefaultBlockSize)
    , PageClusterSize(PageClusterPageCount * PageSize)
    , Storage(std::move(storageGroup))
{
    // TODO(#5895): Remove fallback after proper shards configuration.
    if (!Config.GetPageSize()) {
        SILK_WARN("[%s] page size configuration is missing",
            FileSystemId.c_str());
    }

    const ui64 maxCachedDataPageCount = Config.GetMaxCachedDataPages()
        ? Config.GetMaxCachedDataPages()
        : DefaultMaxCachedDataSize / PageSize;
    if (!Config.GetMaxCachedDataPages()) {
        SILK_WARN("[%s] max cached data pages configuration is missing",
            FileSystemId.c_str());
    }

    const ui64 metadataPageCount = CalcRequiredMetadataPageCount(
        Config,
        PageSize,
        &DataPageClusterCount);
    const ui64 cachedPageCount = metadataPageCount + maxCachedDataPageCount;
    PageStore = CreatePageStore(Storage, {
        .PageSize = PageSize,
        .PinnedPageCount = metadataPageCount,
        .MaxCachedPageCount = cachedPageCount,
    });
    SILK_INFO("pagestore pinned pages=%lu", metadataPageCount);
    SILK_INFO("pagestore cached pages=%lu", cachedPageCount);

    InitDataStructures();
}

/* static */ ui64 THashTableIndexShardImpl::CalcRequiredMetadataPageCount(
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config,
    ui32 pageSize,
    ui64* dataPageClusterCount)
{
    ui64 totalPageCount = 0;

    const ui64 superBlockPageCount = TSuperBlock::CalcRequiredPageCount();
    SILK_INFO("superblock metadata pages=%lu", superBlockPageCount);
    totalPageCount += superBlockPageCount;

    const ui64 nodeTablePageCount = TNodeTable::CalcRequiredPageCount(
        config.GetNodesPerGroup(),
        pageSize);
    SILK_INFO("node table metadata pages=%lu", nodeTablePageCount);
    totalPageCount += nodeTablePageCount;

    const ui64 nameTablePageCount = TNameTable::CalcRequiredPageCount(
        config.GetNodesPerGroup(),
        pageSize);
    SILK_INFO("name table metadata pages=%lu", nameTablePageCount);
    totalPageCount += nameTablePageCount;

    const ui64 nodeSlotCount =
        TNodeTable::CalcSlotCount(config.GetNodesPerGroup(), pageSize);
    const ui64 handleTablePageCount = THandleTable::CalcRequiredPageCount(
        nodeSlotCount,
        HandlesPerNode * nodeSlotCount,
        pageSize);
    SILK_INFO("handle table metadata pages=%lu", handleTablePageCount);
    totalPageCount += handleTablePageCount;

    const ui64 lockTablePageCount = TLockTable::CalcRequiredPageCount(
        config.GetNodesPerGroup(),
        pageSize);
    SILK_INFO("lock table metadata pages=%lu", lockTablePageCount);
    totalPageCount += lockTablePageCount;

    const ui64 sessionCount = config.GetSessionsPerGroup()
        ? config.GetSessionsPerGroup() : DefaultSessionsPerGroup;
    const ui64 sessionTablePageCount = TSessionTable::CalcRequiredPageCount(
        sessionCount,
        pageSize);
    SILK_INFO("session table metadata pages=%lu", sessionTablePageCount);
    totalPageCount += sessionTablePageCount;

    const ui64 dupCacheTablePageCount = TDupCacheTable::CalcRequiredPageCount(
        sessionCount,
        pageSize);
    SILK_INFO("dup cache table metadata pages=%lu", dupCacheTablePageCount);
    totalPageCount += dupCacheTablePageCount;

    //
    // The data area takes what is left of the expected group capacity after
    // the metadata.
    //

    const ui64 capacityPageCount = config.GetExpectedGroupCapacity() / pageSize;
    *dataPageClusterCount = CalcDataPageClusterCount(
        capacityPageCount,
        totalPageCount,
        pageSize);
    SILK_INFO("data page clusters=%lu", *dataPageClusterCount);

    const ui64 pageIndexPageCount =
        THashTablePageIndex::CalcRequiredPageCount(
            *dataPageClusterCount,
            pageSize);
    SILK_INFO("page index metadata pages=%lu", pageIndexPageCount);
    totalPageCount += pageIndexPageCount;

    const ui64 pageAllocatorPageCount =
        TPageAllocator::CalcRequiredPageCount(
            *dataPageClusterCount,
            pageSize);
    SILK_INFO("page allocator metadata pages=%lu", pageAllocatorPageCount);
    totalPageCount += pageAllocatorPageCount;

    //
    // Happens only if the metadata alone does not fit.
    //

    const ui64 layoutPageCount =
        RoundUp(totalPageCount, PageClusterPageCount)
        + *dataPageClusterCount * PageClusterPageCount;
    if (layoutPageCount > capacityPageCount) {
        SILK_WARN(
            "layout does not fit into the expected group capacity:"
            " capacity pages=%lu, layout pages=%lu",
            capacityPageCount,
            layoutPageCount);
    }

    return totalPageCount;
}

//
// (Re)creates the in-memory wrappers over the persistent structures,
// dropping all their cached state (free-bit stacks, slot pointers).
// Called from the ctor and from Format after the page wipe.
//

void THashTableIndexShardImpl::InitDataStructures()
{
    ui64 firstPageNo = 0;
    const ui64 superBlockOffset = firstPageNo * PageSize;
    SILK_INFO("superblock offset=%lu", superBlockOffset);
    const ui64 superBlockPageCount =
        SuperBlock.Init(firstPageNo, PageStore);
    firstPageNo += superBlockPageCount;

    const ui64 nodeTableOffset = firstPageNo * PageSize;
    SILK_INFO("node table offset=%lu", nodeTableOffset);
    const ui64 nodeTablePageCount =
        Nodes.Init(Config.GetNodesPerGroup(), firstPageNo, PageStore);
    firstPageNo += nodeTablePageCount;

    const ui64 nameTableOffset = firstPageNo * PageSize;
    SILK_INFO("name table offset=%lu", nameTableOffset);
    const ui64 nameTablePageCount =
        Names.Init(Config.GetNodesPerGroup(), firstPageNo, PageStore);
    firstPageNo += nameTablePageCount;

    const ui64 handleTableOffset = firstPageNo * PageSize;
    SILK_INFO("handle table offset=%lu", handleTableOffset);
    const ui64 handleTablePageCount = Handles.Init(
        Nodes.GetSlotCount(),
        HandlesPerNode * Nodes.GetSlotCount(),
        firstPageNo,
        PageStore);
    firstPageNo += handleTablePageCount;

    const ui64 lockTableOffset = firstPageNo * PageSize;
    SILK_INFO("lock table offset=%lu", lockTableOffset);
    const ui64 lockTablePageCount = Locks.Init(
        Config.GetNodesPerGroup(),
        firstPageNo,
        PageStore);
    firstPageNo += lockTablePageCount;

    const ui64 sessionTableOffset = firstPageNo * PageSize;
    SILK_INFO("session table offset=%lu", sessionTableOffset);
    const ui64 sessionCount = Config.GetSessionsPerGroup()
        ? Config.GetSessionsPerGroup() : DefaultSessionsPerGroup;
    const ui64 sessionTablePageCount = Sessions.Init(
        sessionCount,
        firstPageNo,
        PageStore);
    firstPageNo += sessionTablePageCount;

    const ui64 dupCacheTableOffset = firstPageNo * PageSize;
    SILK_INFO("dup cache table offset=%lu", dupCacheTableOffset);
    const ui64 dupCacheTablePageCount =
        DupCacheTable.Init(sessionCount, firstPageNo, PageStore);
    firstPageNo += dupCacheTablePageCount;
    DupCache.Clear();
    UsedDupCacheEntryCount = 0;

    const ui64 pageIndexOffset = firstPageNo * PageSize;
    SILK_INFO("page index offset=%lu", pageIndexOffset);
    const ui64 pageIndexPageCount = PageIndex.Init(
        DataPageClusterCount,
        firstPageNo,
        PageStore);
    firstPageNo += pageIndexPageCount;

    const ui64 pageAllocatorOffset = firstPageNo * PageSize;
    SILK_INFO("page allocator offset=%lu", pageAllocatorOffset);
    const ui64 pageAllocatorPageCount = PageAllocator.Init(
        DataPageClusterCount,
        firstPageNo,
        PageStore);
    firstPageNo += pageAllocatorPageCount;

    SILK_INFO("slack space offset=%lu", firstPageNo * PageSize);

    SILK_INFO("superblock slots=%lu", SuperBlock.GetSlotCount());
    SILK_INFO("node table slots=%lu", Nodes.GetSlotCount());
    SILK_INFO("name table slots=%lu", Names.GetSlotCount());
    SILK_INFO("handle table slots=%lu", Handles.GetSlotCount());
    SILK_INFO("lock table slots=%lu", Locks.GetSlotCount());
    SILK_INFO("session table slots=%lu", Sessions.GetSlotCount());
    SILK_INFO("dup cache table slots=%lu", DupCacheTable.GetSlotCount());
    SILK_INFO("page index table slots=%lu", PageIndex.GetSlotCount());
    SILK_INFO("page allocator bits=%lu", PageAllocator.GetBitCount());

    std::lock_guard g(LayoutMutex);

    Layout = {
        {
            .Name = "SuperBlock",
            .OffsetBytes = superBlockOffset,
            .SizeBytes = superBlockPageCount * PageSize,
            .SlotSize = SuperBlockSlotSize,
            .SlotCount = SuperBlock.GetSlotCount(),
            .Component = &SuperBlock,
        },
        {
            .Name = "NodeTable",
            .OffsetBytes = nodeTableOffset,
            .SizeBytes = nodeTablePageCount * PageSize,
            .SlotSize = NodeSlotSize,
            .SlotCount = Nodes.GetSlotCount(),
            .Component = &Nodes,
            .LoadUponInit = true,
        },
        {
            .Name = "NameTable",
            .OffsetBytes = nameTableOffset,
            .SizeBytes = nameTablePageCount * PageSize,
            .SlotSize = NameSlotSize,
            .SlotCount = Names.GetSlotCount(),
            .Component = &Names,
        },
        {
            .Name = "HandleTable",
            .OffsetBytes = handleTableOffset,
            .SizeBytes = handleTablePageCount * PageSize,
            .SlotSize = HandleSlotSize,
            .SlotCount = Handles.GetSlotCount(),
            .Component = &Handles,
        },
        {
            .Name = "LockTable",
            .OffsetBytes = lockTableOffset,
            .SizeBytes = lockTablePageCount * PageSize,
            .SlotSize = LockTableSlotSize,
            .SlotCount = Locks.GetSlotCount(),
            .Component = &Locks,
        },
        {
            .Name = "SessionTable",
            .OffsetBytes = sessionTableOffset,
            .SizeBytes = sessionTablePageCount * PageSize,
            .SlotSize = SessionSlotSize,
            .SlotCount = Sessions.GetSlotCount(),
            .Component = &Sessions,
        },
        {
            .Name = "DupCacheTable",
            .OffsetBytes = dupCacheTableOffset,
            .SizeBytes = dupCacheTablePageCount * PageSize,
            .SlotSize = DupCacheSlotSize,
            .SlotCount = DupCacheTable.GetSlotCount(),
            .Component = &DupCacheTable,
            .LoadUponInit = true,
        },
        {
            .Name = "PageIndex",
            .OffsetBytes = pageIndexOffset,
            .SizeBytes = pageIndexPageCount * PageSize,
            .SlotSize = NodePageClusterSlotSize,
            .SlotCount = PageIndex.GetSlotCount(),
            .Component = &PageIndex,
        },
        {
            .Name = "PageAllocatorBitmap",
            .OffsetBytes = pageAllocatorOffset,
            .SizeBytes = PageAllocator.GetMetadataSize(),
            .SlotSize = 0,
            .SlotCount = PageAllocator.GetBitCount(),
            .Component = &PageAllocator,
        },
        {
            .Name = "DataPages",
            .OffsetBytes = PageAllocator.GetDataOffset(),
            .SizeBytes = PageAllocator.GetDataSize(),
            .SlotSize = PageClusterSize,
            .SlotCount = PageAllocator.GetBitCount(),
            .Component = nullptr,
        },
    };
}

TLoggingContext THashTableIndexShardImpl::MakeLoggingContext() const
{
    TLoggingContext lc;
    lc.FileSystemId = FileSystemId;
    return lc;
}

void THashTableIndexShardImpl::DumpLayoutHtml(IOutputStream& out) const
{
    std::lock_guard g(LayoutMutex);
    DumpLayoutComponentsHtml(out, Layout, Config);
}

void THashTableIndexShardImpl::DumpLayoutJson(IOutputStream& out) const
{
    std::lock_guard g(LayoutMutex);
    DumpLayoutComponentsJson(out, Layout, Config);
}

NCloud::NProto::TError THashTableIndexShardImpl::ValidateConfigUpdate(
    const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
    const NCloud::NProto::NFastShard::TFastShardConfig& newConfig) const
{
    const auto& oldPersistentConfig = oldConfig.GetPersistentConfig();
    const auto& newPersistentConfig = newConfig.GetPersistentConfig();

    const ui64 oldNodesPerGroup = oldPersistentConfig.GetNodesPerGroup();
    const ui64 newNodesPerGroup = newPersistentConfig.GetNodesPerGroup();
    if (newNodesPerGroup != oldNodesPerGroup) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "fast shard config nodes per group mismatch: old "
                << oldNodesPerGroup << ", new " << newNodesPerGroup);
    }

    const ui64 oldCapacity = oldPersistentConfig.GetExpectedGroupCapacity();
    const ui64 newCapacity = newPersistentConfig.GetExpectedGroupCapacity();
    if (newCapacity != oldCapacity) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "fast shard config expected group capacity mismatch: old "
                << oldCapacity << ", new " << newCapacity);
    }

    const ui64 oldSessionsPerGroup = oldPersistentConfig.GetSessionsPerGroup();
    const ui64 newSessionsPerGroup = newPersistentConfig.GetSessionsPerGroup();
    const bool sessionsPerGroupMatches = oldSessionsPerGroup
        ? oldSessionsPerGroup == newSessionsPerGroup
        : !newSessionsPerGroup
        || newSessionsPerGroup == DefaultSessionsPerGroup;
    if (!sessionsPerGroupMatches) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "fast shard config expected sessions per group mismatch:"
                << " old " << oldSessionsPerGroup
                << ", new " << newSessionsPerGroup
                << ", default " << DefaultSessionsPerGroup);
    }

    return {};
}

NProto::TError THashTableIndexShardImpl::CollectStats(
    TFileSystemShardStats* stats) const
{
    *stats = {};

    //
    // The scan has to see a stable shard: the data structures keep in-memory
    // state which the operations change under Mutex (e.g. the free bit
    // tracking of the page allocator), and Format recreates the structures
    // under Mutex. The scan is O(n) in the size of the structures, so it
    // stalls the operations for its whole duration - the regular reporting
    // uses CollectBasicStats.
    //

    std::lock_guard g(Mutex);

    auto e = CheckReady();
    if (HasError(e)) {
        return e;
    }

    e = SuperBlock.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = Nodes.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = Names.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = Handles.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = Locks.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = Sessions.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = PageIndex.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = PageAllocator.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    e = DupCacheTable.CollectStats(stats);
    if (HasError(e)) {
        return e;
    }

    return {};
}

NProto::TError THashTableIndexShardImpl::CollectBasicStats(
    TFileSystemShardStats* stats) const
{
    *stats = {};

    std::lock_guard g(Mutex);

    auto e = CheckReady();
    if (HasError(e)) {
        return e;
    }

    TSuperBlockSlot slot{};
    e = SuperBlock.ReadSlot(&slot);
    if (HasError(e)) {
        return e;
    }

    stats->LastNodeId = slot.LastNodeId;
    stats->LastHandleId = slot.LastHandleId;
    stats->LastSessionKey = slot.LastSessionKey;

    stats->UsedNodeCount = slot.UsedNodeCount;
    stats->UsedNameCount = slot.UsedNameCount;
    stats->UsedHandleCount = slot.UsedHandleCount;
    stats->UsedPageCount = slot.UsedPageClusterCount * PageClusterPageCount;
    stats->UsedSessionCount = slot.UsedSessionCount;
    stats->UsedLockCount = slot.UsedLockCount;

    //
    // The capacities are the same as the ones reported by CollectStats.
    //

    stats->TotalNodeCount = Nodes.GetSlotCount();
    stats->TotalNameCount = Names.GetSlotCount();
    stats->TotalHandleCount = Handles.GetHandleSlotCount();
    stats->TotalSessionCount = Sessions.GetSlotCount();
    stats->TotalLockCount = Locks.GetSlotCount();
    stats->TotalPageCount =
        Min(PageIndex.GetSlotCount(), PageAllocator.GetBitCount())
        * PageClusterPageCount;

    stats->UsedDupCacheEntryCount = UsedDupCacheEntryCount;
    stats->TotalDupCacheEntryCount = DupCacheTable.GetSlotCount();

    return {};
}

//
// Called after the log record of the write is committed or rolled back, see
// TPageAllocator::CompleteDeallocations. The committed page index has to be
// updated before the page clusters become available: a reader which has
// looked them up in the previous committed version has pinned them by then.
//

void THashTableIndexShardImpl::CompleteDeallocations(
    const TWriteContext& writeContext)
{
    if (writeContext.DeallocatedPageClusterIds.empty()) {
        return;
    }

    std::lock_guard g(Mutex);
    PageAllocator.CompleteDeallocations(writeContext);
}

NProto::TError THashTableIndexShardImpl::CheckInitialized() const
{
    if (Initialized) {
        return {};
    }

    return MakeError(E_REJECTED, "shard is not initialized yet");
}

NProto::TError THashTableIndexShardImpl::CheckReady() const
{
    auto error = CheckInitialized();
    if (HasError(error)) {
        return error;
    }

    if (Ready) {
        return {};
    }

    return MakeError(E_INVALID_STATE, "detected incompatible format");
}

}   // namespace NCloud::NFastShard
