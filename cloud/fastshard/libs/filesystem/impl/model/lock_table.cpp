#include "lock_table.h"

#include "helpers.h"

#include <cloud/storage/core/libs/filesystem/error.h>

#include <util/digest/city.h>
#include <util/generic/utility.h>
#include <util/generic/ylimits.h>
#include <util/generic/ymath.h>
#include <util/string/builder.h>

#include <algorithm>
#include <tuple>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ErrorTooManyLocks(ui64 nodeId)
{
    return MakeError(
        E_FS_NOLCK,
        TStringBuilder() << "too many locks, node " << nodeId);
}

NProto::TError ErrorEmptyRange(const TLockEntry& lock)
{
    return MakeError(
        E_ARGUMENT,
        TStringBuilder()
            << "empty lock range [" << lock.Offset << ", " << lock.End << ")");
}

ui64 CalcSlotPageCount(ui64 nodesPerGroup, ui64 pageSize)
{
    ui64 slotsPerPage = pageSize / LockTableSlotSize;
    ui64 maxSlotCount = (LockTableSize / pageSize) * slotsPerPage;

    ui64 nodeSlotCount = CeilDiv(nodesPerGroup, LockTableNodesPerSlot);
    ui64 slotCount = Min(
        RoundUp(nodeSlotCount, slotsPerPage),
        maxSlotCount);

    return slotCount / slotsPerPage;
}

////////////////////////////////////////////////////////////////////////////////

bool HasSameOwner(const TLockEntry& lhs, const TLockEntry& rhs)
{
    return lhs.SessionKey == rhs.SessionKey && lhs.OwnerId == rhs.OwnerId;
}

bool Overlaps(const TLockEntry& lhs, const TLockEntry& rhs)
{
    return lhs.Offset < rhs.End && rhs.Offset < lhs.End;
}

bool IsBefore(const TLockEntry& lhs, const TLockEntry& rhs)
{
    return std::tie(lhs.SessionKey, lhs.OwnerId, lhs.Offset) <
           std::tie(rhs.SessionKey, rhs.OwnerId, rhs.Offset);
}

bool CanMerge(const TLockEntry& lhs, const TLockEntry& rhs)
{
    return HasSameOwner(lhs, rhs) &&
           lhs.HandleId == rhs.HandleId &&
           lhs.Exclusive == rhs.Exclusive &&
           lhs.Pid == rhs.Pid &&
           lhs.End == rhs.Offset;
}

// Returns false if the slot is full.
bool InsertEntry(TLockTableSlot& slot, ui32 pos, const TLockEntry& entry)
{
    if (slot.EntryCount == LockTableSlotEntryCount) {
        return false;
    }

    TLockEntry* end = slot.Entries + slot.EntryCount;
    std::copy_backward(slot.Entries + pos, end, end + 1);
    slot.Entries[pos] = entry;
    ++slot.EntryCount;
    return true;
}

void RemoveEntry(TLockTableSlot& slot, ui32 pos)
{
    TLockEntry* end = slot.Entries + slot.EntryCount;
    std::copy(slot.Entries + pos + 1, end, slot.Entries + pos);
    --slot.EntryCount;
    slot.Entries[slot.EntryCount] = {};
}

void MergeWithNext(TLockTableSlot& slot, ui32 pos)
{
    if (pos + 1 < slot.EntryCount &&
        CanMerge(slot.Entries[pos], slot.Entries[pos + 1]))
    {
        slot.Entries[pos].End = slot.Entries[pos + 1].End;
        RemoveEntry(slot, pos + 1);
    }
}

// Returns false if the slot has no room for the lock.
bool AddLock(TLockTableSlot& slot, const TLockEntry& lock)
{
    ui32 pos = 0;
    while (pos < slot.EntryCount && IsBefore(slot.Entries[pos], lock)) {
        ++pos;
    }

    if (pos && CanMerge(slot.Entries[pos - 1], lock)) {
        slot.Entries[pos - 1].End = lock.End;
        MergeWithNext(slot, pos - 1);
        return true;
    }

    if (pos < slot.EntryCount && CanMerge(lock, slot.Entries[pos])) {
        slot.Entries[pos].Offset = lock.Offset;
        return true;
    }

    return InsertEntry(slot, pos, lock);
}

// Returns EntryCount if no lock of another owner conflicts with the lock.
ui32 FindConflict(const TLockTableSlot& slot, const TLockEntry& lock)
{
    for (ui32 i = 0; i < slot.EntryCount; ++i) {
        const TLockEntry& entry = slot.Entries[i];
        if (HasSameOwner(entry, lock) || !Overlaps(entry, lock)) {
            continue;
        }

        if (entry.Exclusive || lock.Exclusive) {
            return i;
        }
    }

    return slot.EntryCount;
}

bool HasLocks(const TLockTableSlot& slot, const TLockEntry& lock)
{
    for (ui32 i = 0; i < slot.EntryCount; ++i) {
        const TLockEntry& entry = slot.Entries[i];
        if (HasSameOwner(entry, lock) && Overlaps(entry, lock)) {
            return true;
        }
    }

    return false;
}

// Returns false if a lock must be split in two and the slot is full.
bool EraseLocks(TLockTableSlot& slot, const TLockEntry& lock)
{
    ui32 i = 0;
    while (i < slot.EntryCount) {
        TLockEntry& entry = slot.Entries[i];
        if (!HasSameOwner(entry, lock) || !Overlaps(entry, lock)) {
            ++i;
            continue;
        }

        const bool hasLeftPart = entry.Offset < lock.Offset;
        const bool hasRightPart = lock.End < entry.End;

        if (hasLeftPart && hasRightPart) {
            TLockEntry rightPart = entry;
            rightPart.Offset = lock.End;
            if (!InsertEntry(slot, i + 1, rightPart)) {
                return false;
            }

            entry.End = lock.Offset;
            return true;
        }

        if (hasLeftPart) {
            entry.End = lock.Offset;
            ++i;
            continue;
        }

        if (hasRightPart) {
            entry.Offset = lock.End;
            ++i;
            continue;
        }

        RemoveEntry(slot, i);
    }

    return true;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TLockTable::CalcRequiredPageCount(
    ui64 nodesPerGroup,
    ui32 pageSize)
{
    // FormatPage and the slots.
    return 1 + CalcSlotPageCount(nodesPerGroup, pageSize);
}

ui64 TLockTable::Init(
    ui64 nodesPerGroup,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder(Id);

    const ui64 pageSize = pageStore->GetPageSize();

    FormatPage.Init(firstPageNo, pageStore);
    firstPageNo += 1;

    debuilder.RegisterOffset("Slots", firstPageNo);

    const ui64 pageCount = CalcSlotPageCount(nodesPerGroup, pageSize);
    const TLockTableLayout layout{
        .Slots = {.FirstPageNo = firstPageNo, .PageCount = pageCount},
    };
    TLockTableSlot tombstone{};
    tombstone.NodeId = Max<ui64>();
    Slots = std::make_unique<TSlots>(
        firstPageNo,
        pageCount,
        pageSize,
        LockTableSlotSize,
        tombstone,
        std::move(pageStore),
        [](const TLockTableSlot& s) -> ui64 { return s.NodeId; },
        [](const ui64& nodeId) -> ui64 {
            return CityHash64(
                reinterpret_cast<const char*>(&nodeId),
                sizeof(nodeId));
        });

    RegisterLayout(debuilder, 1 + pageCount, layout);

    return 1 + pageCount;
}

NProto::TError TLockTable::Acquire(
    ui64 nodeId,
    ui8 origin,
    const TLockEntry& lock,
    TWriteContext& writeContext,
    i64* lockCount)
{
    *lockCount = 0;

    if (lock.End <= lock.Offset) {
        return ErrorEmptyRange(lock);
    }

    TLockTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Slots->GetForUpdate(writeContext.Lsn, nodeId, &slot, &slotNo);
    if (HasError(error) && error.GetCode() != E_FS_NOENT) {
        return error;
    }

    bool exists = !HasError(error);
    if (!exists) {
        slot = {};
        slot.NodeId = nodeId;
        slot.Origin = origin;
    }

    if (slot.Origin != origin) {
        return NFileSystem::ErrorIncompatibleLockOriginLocks();
    }

    if (FindConflict(slot, lock) != slot.EntryCount) {
        return NFileSystem::ErrorIncompatibleLocks();
    }

    if (!EraseLocks(slot, lock) || !AddLock(slot, lock)) {
        return ErrorTooManyLocks(nodeId);
    }

    if (exists) {
        return Slots->Update(
            writeContext.Lsn,
            slot,
            slotNo,
            writeContext.PageGroups);
    }

    error = Slots->Put(writeContext.Lsn, slot, writeContext.PageGroups);
    if (error.GetCode() == E_FS_OUT_OF_SPACE) {
        return ErrorTooManyLocks(nodeId);
    }

    *lockCount = 1;
    return error;
}

NProto::TError TLockTable::Release(
    ui64 nodeId,
    ui8 origin,
    const TLockEntry& lock,
    TWriteContext& writeContext,
    i64* lockCount)
{
    *lockCount = 0;

    if (lock.End <= lock.Offset) {
        return ErrorEmptyRange(lock);
    }

    TLockTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Slots->GetForUpdate(writeContext.Lsn, nodeId, &slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return {};
    }

    if (HasError(error)) {
        return error;
    }

    if (slot.Origin != origin) {
        return NFileSystem::ErrorIncompatibleLockOriginLocks();
    }

    if (!HasLocks(slot, lock)) {
        return {};
    }

    if (!EraseLocks(slot, lock)) {
        return ErrorTooManyLocks(nodeId);
    }

    if (slot.EntryCount) {
        return Slots->Update(
            writeContext.Lsn,
            slot,
            slotNo,
            writeContext.PageGroups);
    }

    *lockCount = -1;
    return Slots->Delete(
        writeContext.Lsn,
        nodeId,
        &slot,
        writeContext.PageGroups);
}

NProto::TError TLockTable::Test(
    ui64 nodeId,
    ui8 origin,
    const TLockEntry& lock,
    TLockEntry* conflict,
    ui8* nodeOrigin) const
{
    if (lock.End <= lock.Offset) {
        return ErrorEmptyRange(lock);
    }

    TLockTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Slots->GetForLookup(nodeId, &slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return {};
    }

    if (HasError(error)) {
        return error;
    }

    if (slot.Origin != origin) {
        *nodeOrigin = slot.Origin;
        return NFileSystem::ErrorIncompatibleLockOriginLocks();
    }

    const ui32 pos = FindConflict(slot, lock);
    if (pos != slot.EntryCount) {
        *conflict = slot.Entries[pos];
        return NFileSystem::ErrorIncompatibleLocks();
    }

    return {};
}

NProto::TError TLockTable::ReleaseHandleLocks(
    ui64 nodeId,
    ui64 handleId,
    TWriteContext& writeContext,
    i64* lockCount)
{
    *lockCount = 0;

    TLockTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Slots->GetForUpdate(writeContext.Lsn, nodeId, &slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return {};
    }

    if (HasError(error)) {
        return error;
    }

    const ui32 entryCount = slot.EntryCount;
    ui32 i = 0;
    while (i < slot.EntryCount) {
        if (slot.Entries[i].HandleId == handleId) {
            RemoveEntry(slot, i);
        } else {
            ++i;
        }
    }

    if (slot.EntryCount == entryCount) {
        return {};
    }

    if (slot.EntryCount) {
        return Slots->Update(
            writeContext.Lsn,
            slot,
            slotNo,
            writeContext.PageGroups);
    }

    *lockCount = -1;
    return Slots->Delete(
        writeContext.Lsn,
        nodeId,
        &slot,
        writeContext.PageGroups);
}

NProto::TError TLockTable::CollectStats(TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto error = Slots->CollectStats(&slotStats);
    if (HasError(error)) {
        return error;
    }

    stats->TotalLockCount = slotStats.SlotCount;
    stats->UsedLockCount = slotStats.ValueCount;
    return {};
}

}   // namespace NCloud::NFastShard
