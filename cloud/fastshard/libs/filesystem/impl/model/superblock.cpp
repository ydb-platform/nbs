#include "superblock.h"

#include <cloud/storage/core/libs/filesystem/ids.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

void ApplyDelta(ui64& counter, i64 delta)
{
    if (delta < 0 && static_cast<ui64>(-delta) > counter) {
        counter = 0;
        return;
    }

    counter += delta;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TSuperBlock::CalcRequiredPageCount()
{
    ui64 totalPageCount = 0;

    //
    // FormatPage.
    //

    totalPageCount += 1;

    //
    // Content.
    //

    totalPageCount += 1;

    return totalPageCount;
}

ui64 TSuperBlock::Init(ui64 firstPageNo, IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder(Id);
    TSuperBlockLayout layout;

    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Content", firstPageNo);
        PageNo = firstPageNo;
        layout.Content = {.FirstPageNo = firstPageNo, .PageCount = 1};

        totalPageCount += 1;
        firstPageNo += 1;
    }

    RegisterLayout(debuilder, totalPageCount, layout);
    PageStore = std::move(pageStore);

    return totalPageCount;
}

NProto::TError TSuperBlock::AccessSlot(
    ui64 lsn,
    TBuffer& page,
    TSuperBlockSlot* slot)
{
    auto error = PageStore->ReadPageForUpdate(lsn, PageNo, &page);
    if (HasError(error)) {
        return error;
    }

    Y_ABORT_UNLESS(page.Size() == PageStore->GetPageSize());

    char* slotPtr = reinterpret_cast<char*>(slot);
    memcpy(slotPtr, page.Data(), sizeof(*slot));
    const bool isEmpty =
        *slotPtr == 0 && memcmp(slotPtr, slotPtr + 1, sizeof(*slot) - 1) == 0;
    if (isEmpty) {
        slot->LastNodeId = 1;
        slot->LastHandleId = 1;
    }

    if (slot->LastNodeId >=
        NFileSystem::ShardedId(Max<ui64>(), 0 /* shardNo */))
    {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder() << "NodeId overflow: " << slot->LastNodeId);
    }

    if (slot->LastHandleId >=
        NFileSystem::ShardedId(Max<ui64>(), 0 /* shardNo */))
    {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder() << "HandleId overflow: " << slot->LastHandleId);
    }

    return {};
}

NProto::TError TSuperBlock::AllocateNodeId(
    TWriteContext& writeContext,
    ui64* nodeId)
{
    TBuffer page;
    TSuperBlockSlot slot;
    auto error = AccessSlot(writeContext.Lsn, page, &slot);
    if (HasError(error)) {
        return error;
    }

    *nodeId = ++slot.LastNodeId;

    page.Clear();
    page.Resize(PageStore->GetPageSize());

    memcpy(page.Data(), reinterpret_cast<char*>(&slot), sizeof(slot));

    return PageStore->WritePage(
        writeContext.Lsn,
        PageNo,
        page,
        writeContext.PageGroups);
}

NProto::TError TSuperBlock::AllocateHandleId(
    TWriteContext& writeContext,
    ui64* handleId)
{
    TBuffer page;
    TSuperBlockSlot slot;
    auto error = AccessSlot(writeContext.Lsn, page, &slot);
    if (HasError(error)) {
        return error;
    }

    *handleId = ++slot.LastHandleId;

    page.Clear();
    page.Resize(PageStore->GetPageSize());

    memcpy(page.Data(), reinterpret_cast<char*>(&slot), sizeof(slot));

    return PageStore->WritePage(
        writeContext.Lsn,
        PageNo,
        page,
        writeContext.PageGroups);
}

NProto::TError TSuperBlock::AllocateSessionKey(
    TWriteContext& writeContext,
    ui64* sessionKey)
{
    TBuffer page;
    TSuperBlockSlot slot;
    auto error = AccessSlot(writeContext.Lsn, page, &slot);
    if (HasError(error)) {
        return error;
    }

    *sessionKey = ++slot.LastSessionKey;

    page.Clear();
    page.Resize(PageStore->GetPageSize());

    memcpy(page.Data(), reinterpret_cast<char*>(&slot), sizeof(slot));

    return PageStore->WritePage(
        writeContext.Lsn,
        PageNo,
        page,
        writeContext.PageGroups);
}

NProto::TError TSuperBlock::UpdateCounters(
    TWriteContext& writeContext,
    const TSuperBlockCounterDelta& delta)
{
    TBuffer page;
    TSuperBlockSlot slot;
    auto error = AccessSlot(writeContext.Lsn, page, &slot);
    if (HasError(error)) {
        return error;
    }

    ApplyDelta(slot.UsedNodeCount, delta.NodeCount);
    ApplyDelta(slot.UsedNameCount, delta.NameCount);
    ApplyDelta(slot.UsedHandleCount, delta.HandleCount);
    ApplyDelta(slot.UsedPageClusterCount, delta.PageClusterCount);
    ApplyDelta(slot.UsedSessionCount, delta.SessionCount);
    ApplyDelta(slot.UsedLockCount, delta.LockCount);

    return WriteSlot(writeContext, slot);
}

NProto::TError TSuperBlock::WriteSlot(
    TWriteContext& writeContext,
    const TSuperBlockSlot& slot)
{
    TBuffer page;
    page.Resize(PageStore->GetPageSize());
    memset(page.Data(), 0, page.Size());
    memcpy(page.Data(), reinterpret_cast<const char*>(&slot), sizeof(slot));

    return PageStore->WritePage(
        writeContext.Lsn,
        PageNo,
        std::move(page),
        writeContext.PageGroups);
}

NProto::TError TSuperBlock::ReadSlot(TSuperBlockSlot* slot) const
{
    TBuffer page;
    auto error = PageStore->ReadPageForLookup(PageNo, &page);
    if (HasError(error)) {
        return error;
    }

    Y_ABORT_UNLESS(page.Size() == PageStore->GetPageSize());

    memcpy(reinterpret_cast<char*>(slot), page.Data(), sizeof(*slot));
    return {};
}

NProto::TError TSuperBlock::CollectStats(TFileSystemShardStats* stats) const
{
    TSuperBlockSlot slot;
    auto error = ReadSlot(&slot);
    if (HasError(error)) {
        return error;
    }

    stats->LastNodeId = slot.LastNodeId;
    stats->LastHandleId = slot.LastHandleId;
    stats->LastSessionKey = slot.LastSessionKey;

    return {};
}

}   // namespace NCloud::NFastShard
